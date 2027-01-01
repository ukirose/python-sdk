package main

import "testing"

// What the cost program reads from Linux, from Redis and from the log of daprd.
func TestReads(t *testing.T) {
	stat := "4242 (da prd) x) S 1 4242 4242 0 -1 4194560 100 0 0 0 250 50 0 0 20 0 12 0 1000 1 1 1"
	if got := cpuMs(stat); got != 3000 {
		t.Errorf("cpu time is %v ms, want 3000", got)
	}
	busy, total := busyTotal("cpu  100 5 45 800 50 0 10 0 7 0\ncpu0 1 2 3 4\n")
	if busy != 160 || total != 1010 {
		t.Errorf("busy %v of %v, want 160 of 1010", busy, total)
	}
	s := redisStats("# Commandstats\r\ncmdstat_hset:calls=90,usec=10,usec_per_call=0.1\r\n" +
		"cmdstat_eval:calls=1,usec=500,usec_per_call=500.00,rejected_calls=0,failed_calls=0\r\n" +
		"cmdstat_evalsha:calls=3,usec=1500,usec_per_call=500.00,rejected_calls=0,failed_calls=0\r\n")
	if s.commits != 4 || s.saves != 4 || s.saveMs != 2 {
		t.Errorf("redis says %+v, want 4 commits in 2 ms", s)
	}
	logged := `time="x" msg="TURN STATS pid=7 save_first=true save_first_turns=1 janitors=0 save_sum_us=900" app_id=a` + "\n" +
		`time="y" msg="TURN STATS pid=7 save_first=true save_first_turns=3 janitors=2 save_sum_us=2700" app_id=a` + "\n"
	if c := turnStats([]byte(logged)); c["save_first_turns"] != 3 || c["janitors"] != 2 || c["save_sum_us"] != 2700 {
		t.Errorf("the log says %v, want the newest line", c)
	}
	if c := turnStats([]byte("no counters")); c != nil {
		t.Errorf("a daprd without counters says %v, want nil", c)
	}
}
