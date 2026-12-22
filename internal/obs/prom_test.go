package obs

import (
	"strings"
	"testing"
)

func TestExposition(t *testing.T) {
	r := &Registry{}
	c := r.NewCounter("x_total", "help", "queue")
	c.Inc("a")
	c.Add(2, `we"ird`)
	g := r.NewGauge("y", "help")
	g.Set(3.5)
	h := r.NewHistogram("z_seconds", "help", []float64{.1, 1}, "queue")
	h.Observe(.05, "a")
	h.Observe(.5, "a")
	h.Observe(5, "a")
	var b strings.Builder
	r.Write(&b)
	out := b.String()
	for _, want := range []string{
		"# TYPE x_total counter", `x_total{queue="a"} 1`, `x_total{queue="we\"ird"} 2`,
		"# TYPE y gauge", "y 3.5",
		`z_seconds_bucket{queue="a",le="0.1"} 1`, `z_seconds_bucket{queue="a",le="1"} 2`,
		`z_seconds_bucket{queue="a",le="+Inf"} 3`, `z_seconds_count{queue="a"} 3`, `z_seconds_sum{queue="a"} 5.55`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in\n%s", want, out)
		}
	}
}
