CREATE TABLE IF NOT EXISTS jobs(
 id bigserial primary key, queue text not null, key text not null,payload jsonb not null,
 status text not null default 'ready',available timestamptz default now(),
 attempts int default 0,cap int default 3,token uuid,expiry timestamptz,last_error text,
 created timestamptz default now(), unique(queue,key));
CREATE INDEX IF NOT EXISTS due ON jobs(available,id) WHERE status='ready';
CREATE INDEX IF NOT EXISTS expired ON jobs(expiry) WHERE status='running';
CREATE TABLE IF NOT EXISTS history(job bigint references jobs,event text,at timestamptz default clock_timestamp());
CREATE TABLE IF NOT EXISTS receipts(queue text,key text,primary key(queue,key));
CREATE OR REPLACE FUNCTION log_state() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF OLD.status<>NEW.status THEN
 INSERT INTO history VALUES(NEW.id,CASE WHEN OLD.status='dead' THEN 'redrive'
 WHEN NEW.last_error='expired' AND OLD.status='running' THEN 'expired'
 ELSE NEW.status END);
 END IF; RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS state ON jobs;
CREATE TRIGGER state AFTER UPDATE ON jobs FOR EACH ROW EXECUTE FUNCTION log_state();
