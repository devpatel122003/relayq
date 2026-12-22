package main

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	_ "github.com/lib/pq"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

//go:embed schema.sql
var schema string
var db *sql.DB

type Job struct {
	ID                int64
	Queue, Key, Token string
	Payload           json.RawMessage
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}
func open() {
	var err error
	db, err = sql.Open("postgres", os.Getenv("DATABASE_URL"))
	must(err)
	db.SetMaxOpenConns(12)
	_, err = db.Exec(schema)
	must(err)
}
func put(j Job) (int64, error) {
	var id int64
	err := db.QueryRow(`insert into jobs(queue,key,payload) values($1,$2,$3)
on conflict(queue,key) do update set key=excluded.key where jobs.payload=excluded.payload returning id`, j.Queue, j.Key, string(j.Payload)).Scan(&id)
	return id, err
}
func api() http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("POST /jobs", func(w http.ResponseWriter, r *http.Request) {
		var j Job
		data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 65536))
		if err != nil {
			w.WriteHeader(413)
			return
		}
		if json.Unmarshal(data, &j) != nil || j.Queue == "" || j.Key == "" || j.Payload == nil {
			w.WriteHeader(400)
			return
		}
		id, err := put(j)
		if errors.Is(err, sql.ErrNoRows) {
			w.WriteHeader(409)
			return
		}
		if err != nil {
			w.WriteHeader(500)
			return
		}
		json.NewEncoder(w).Encode(map[string]int64{"id": id})
	})
	m.HandleFunc("GET /jobs/{id}", func(w http.ResponseWriter, r *http.Request) {
		var s string
		if db.QueryRow("select status from jobs where id=$1", r.PathValue("id")).Scan(&s) != nil {
			w.WriteHeader(404)
			return
		}
		json.NewEncoder(w).Encode(map[string]string{"status": s})
	})
	m.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) { json.NewEncoder(w).Encode(metrics()) })
	return m
}
func claim() (Job, error) {
	var j Job
	err := db.QueryRow(`update jobs set status='running',attempts=attempts+1,token=gen_random_uuid(),expiry=now()+interval '2 seconds',last_error=null
 where id=(select id from jobs where status='ready' and available<=now() order by available,id limit 1 for update skip locked)
 returning id,queue,key,token,payload`).Scan(&j.ID, &j.Queue, &j.Key, &j.Token, &j.Payload)
	return j, err
}
func reap() {
	_, err := db.Exec(`update jobs set status=case when attempts>=cap then 'dead' else 'ready' end,last_error='expired',token=null where status='running' and expiry<=clock_timestamp()`)
	must(err)
}
func change(j Job, op string) bool {
	stmt := map[string]string{"beat": "expiry=now()+interval '2 seconds'", "ack": "status='completed'", "permanent": "status='dead',last_error='permanent'", "retry": `status=case when attempts>=cap then 'dead' else 'ready' end,last_error='retry',available=now()+least(30,power(2,attempts)*(.05+random()*.05))*interval '1 second'`}[op]
	res, err := db.Exec("update jobs set "+stmt+" where id=$1 and token=$2 and status='running' and expiry>clock_timestamp()", j.ID, j.Token)
	must(err)
	n, err := res.RowsAffected()
	must(err)
	return n == 1
}
func receipt(j Job) {
	_, err := db.Exec("insert into receipts values($1,$2) on conflict do nothing", j.Queue, j.Key)
	must(err)
}
func handle(j Job, crash string) {
	if crash == "before" {
		os.Exit(42)
	}
	switch string(j.Payload) {
	case `"poison"`:
		change(j, "retry")
		return
	case `"invalid"`:
		change(j, "permanent")
		return
	}
	receipt(j)
	if crash == "after" {
		os.Exit(42)
	}
	change(j, "ack")
}
func metrics() map[string]any {
	var total, ready, running, completed, dead, expired, retries, receipts int
	var age, p95 float64
	must(db.QueryRow(`select count(*),count(*) filter(where status='ready'),count(*) filter(where status='running'),count(*) filter(where status='completed'),count(*) filter(where status='dead'),coalesce(max(extract(epoch from now()-available)) filter(where status='ready'),0),(select count(*) from history where event='expired'),(select count(*) from receipts) from jobs`).Scan(&total, &ready, &running, &completed, &dead, &age, &expired, &receipts))
	must(db.QueryRow("select coalesce(sum(greatest(attempts-1,0)),0) from jobs").Scan(&retries))
	must(db.QueryRow(`select coalesce(percentile_cont(.95) within group(order by extract(epoch from at-created)),0) from jobs join history on id=job where event='running'`).Scan(&p95))
	return map[string]any{"total": total, "ready": ready, "running": running, "completed": completed, "dead": dead, "expired": expired, "retries": retries, "receipts": receipts, "age": age, "p95_seconds": p95, "pool_wait_ns": db.Stats().WaitDuration}
}
func drain(ctx context.Context, n int, once bool) {
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				j, err := claim()
				if err == sql.ErrNoRows {
					reap()
					if once && metrics()["ready"] == 0 && metrics()["running"] == 0 {
						return
					}
					time.Sleep(30 * time.Millisecond)
					continue
				}
				must(err)
				handle(j, os.Getenv("CRASH"))
			}
		}()
	}
	wg.Wait()
}
func main() {
	open()
	defer db.Close()
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	switch os.Args[1] {
	case "api":
		s := http.Server{Addr: "127.0.0.1:8080", Handler: api(), ReadTimeout: 5 * time.Second}
		go func() { <-ctx.Done(); s.Shutdown(context.Background()) }()
		log.Print(s.ListenAndServe())
	case "worker":
		drain(ctx, 4, false)
	case "seed":
		_, err := put(Job{Queue: "demo", Key: fmt.Sprintf("receipt-%d", time.Now().UnixNano()), Payload: json.RawMessage("7")})
		must(err)
	case "redrive":
		_, err := db.Exec("update jobs set status='ready',attempts=0,available=now() where status='dead' and id=$1", os.Args[2])
		must(err)
	case "bench":
		for _, n := range []int{1, 4, 10} {
			reset()
			_, err := db.Exec("insert into jobs(queue,key,payload) select 'bench',i::text,to_jsonb(i) from generate_series(1,1000)i")
			must(err)
			start := time.Now()
			drain(ctx, n, true)
			m := metrics()
			m["workers"] = n
			m["rate"] = 1000 / time.Since(start).Seconds()
			json.NewEncoder(os.Stdout).Encode(m)
		}
		return
	case "drain":
		drain(ctx, 2, true)
	case "reconcile":
		rows, err := db.Query("select id,status,attempts from jobs order by id")
		must(err)
		defer rows.Close()
		for rows.Next() {
			var id, n int
			var s string
			must(rows.Scan(&id, &s, &n))
			fmt.Println(id, s, n)
		}
	}
	json.NewEncoder(os.Stdout).Encode(metrics())
}
func reset() {
	if os.Getenv("DISPOSABLE") != "yes" {
		panic("requires disposable database")
	}
	_, err := db.Exec("truncate jobs,history,receipts restart identity")
	must(err)
}
