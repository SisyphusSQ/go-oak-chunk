package periodic

import (
	"database/sql"
	"testing"
	"time"
)

func TestOBStartupProbe(t *testing.T) {
	const ms = time.Millisecond
	for _, mode := range []string{"first", "gain", "tooSoon", "few", "ceiling", "warm", "outlier", "lightRead", "throttled", "occupied", "highMean", "highTail", "nearTarget", "weakGain", "rising", "noQueue", "resumed", "recovery", "cooldown", "retry", "legacy", "secondCheck"} {
		t.Run(mode, func(t *testing.T) {
			w := &obFeedbackWindow{batches: 16, rows: 16000, total: 16 * 800 * ms, activeSum: 32, slowFirst: 16}
			w.stages.candidate = 16 * 3 * time.Second
			w.latency[52] = 16
			p := obPipeline{obRun: &obRun{feedbackTarget: 4200, adaptive: true}, startup: true, width: 4, parts: make([]string, 8), out: &OBResult{}}
			p.conns = make([]*sql.Conn, 8)
			p.req.Remaining.RowsPerSec = 5000
			elapsed := 12 * time.Second
			p.feedback.window = w
			switch mode {
			case "gain", "weakGain", "rising":
				p.width = 5
				p.feedback.probe = obPerformance{1100, 800 * ms, 1300 * ms}
				p.feedback.fromFour = true
				if mode == "weakGain" {
					p.feedback.probe.rate = 1300
				}
				if mode == "rising" {
					p.feedback.probe.mean = 650 * ms
				}
			case "tooSoon":
				elapsed = 9 * time.Second
			case "few":
				w.batches = 11
			case "ceiling":
				p.conns = p.conns[:4]
			case "warm":
				p.startup = false
			case "outlier":
				w.slowFirst = 11
			case "lightRead":
				w.stages.candidate = 16 * 1500 * ms
			case "throttled":
				w.stages.throttle = 1
			case "occupied":
				w.activeSum = 40
			case "highMean":
				w.total = 16 * obSlowDelete / 2
			case "highTail":
				w.latency[52] = 0
				w.latency[66] = 16
			case "nearTarget":
				w.rows = 36000
			case "resumed":
				p.out.Cursors = map[string]Cursor{p.parts[0]: {}}
			case "noQueue":
				p.parts = nil
			case "recovery":
				p.groupRecovery = true
			case "cooldown":
				p.feedback.cooldown = 1
			case "retry":
				p.feedback.retrying = true
			case "legacy":
				p.feedbackTarget = 0
			case "secondCheck":
				w.stages.throttle = 1
				if p.feedbackDue(w, elapsed) {
					t.Fatal("rate wait")
				}
				w.stages.throttle = 0
			}
			if got := p.feedbackDue(w, elapsed); got != (mode == "first" || mode == "gain") {
				t.Fatal("early window", got)
			}
		})
	}
}

func TestOBWideRefill(t *testing.T) {
	const ms = time.Millisecond
	for _, mode := range []string{"seven", "eight", "onTarget", "unstarted", "noRows", "permit", "receipt", "dense", "throttle", "few", "recovery", "pressure", "wait", "cost", "slow", "mean", "p95", "cooldown", "occupied"} {
		t.Run(mode, func(t *testing.T) {
			now := time.Now()
			w := &obFeedbackWindow{start: now.Add(-5 * time.Second), rows: 16000, batches: 16, activeSum: 64, permits: 8, receipts: 8, total: 16 * 800 * ms, stages: obStageTotals{candidate: 16 * 30 * ms, beginWait: 16 * 150 * ms}}
			w.latency[50] = 16
			p := obPipeline{obRun: &obRun{feedbackTarget: 4200, eventReception: true}, feedback: obFeedback{window: w}, width: 8, issued: []*obTurn{{finished: now}}, ready: []*obTurn{{}}}
			p.lastPermit = obIOInterval{now.Add(-200 * ms), now}
			p.lastReceipts[1] = obIOInterval{now.Add(-150 * ms), now}
			switch mode {
			case "onTarget":
				w.start = now.Add(-3 * time.Second)
			case "unstarted":
				w.start = time.Time{}
			case "noRows":
				w.rows = 0
			case "seven":
				p.width = 7
			case "permit":
				w.receipts--
			case "receipt":
				w.permits--
			case "dense":
				w.permits--
				w.receipts--
			case "few":
				w.batches--
			case "throttle":
				w.stages.throttle = 1
			case "pressure":
				p.feedback.pressure = obFirstPressure
			case "cooldown":
				p.feedback.cooldown = 1
			case "recovery":
				p.groupRecovery = true
			case "wait":
				w.stages.beginWait = 16 * 90 * ms
			case "cost":
				p.lastPermit.start = now.Add(-120 * ms)
				p.lastReceipts[1].start = now.Add(-90 * ms)
			case "slow":
				w.stages.candidate = 16 * 55 * ms
			case "mean":
				w.total = 16 * obSlowDelete / 2
			case "p95":
				w.latency[50] = 0
				w.latency[66] = 16
			case "occupied":
				w.activeSum = 98
			}
			both := mode == "seven" || mode == "eight"
			if p.deferRefill() != (both || mode == "receipt") || !p.overlapPermitRead() != (both || mode == "permit") {
				t.Fatal("unexpected short read policy")
			}
		})
	}
}

func TestOBStartupTransitions(t *testing.T) {
	events := make(chan obFeedbackEvent, 8)
	p := obPipeline{obRun: &obRun{feedbackTarget: 4200, adaptive: true}, startup: true, width: 4, parts: make([]string, 8), out: &OBResult{},
		feedbackLogger: &obFeedbackLogger{sink: func(e obFeedbackEvent) { events <- e }}}
	p.conns = make([]*sql.Conn, 8)
	p.req.Remaining.BatchSize = 2
	p.req.Remaining.RowsPerSec = 5000
	now := time.Now()
	for _, width := range []int{4, 5} {
		w := &obFeedbackWindow{start: now, batches: 16, rows: int64(width * 3000), activeSum: 32, slowFirst: 16, total: 16 * 800 * time.Millisecond}
		w.latency[52] = 16
		w.stages.candidate = 16 * 3 * time.Second
		p.feedback.window = w
		now = now.Add(12 * time.Second)
		p.observeFeedback(nil, now)
		select {
		case e := <-events:
			if e.reason != "probe_candidate" || e.width != width || e.next != width+1 || p.width != e.next || p.startup != (width == 4) {
				t.Fatalf("step %d: %v startup=%t", width, e, p.startup)
			}
		case <-time.After(time.Second):
			t.Fatal("missing probe")
		}
	}
	w := &obFeedbackWindow{}
	p.feedback.window = w
	for i := 0; i < 5; i++ {
		x := &obTurn{sample: w, firstPage: true}
		x.effect, x.limit, x.page, x.candidate = Committed, 2, make([]Cursor, 2), time.Second
		switch i {
		case 1:
			x.firstPage = false
		case 2:
			x.candidate -= time.Nanosecond
		case 3:
			x.page = x.page[:1]
		case 4:
			x.limit, x.page = 1, x.page[:1]
		}
		p.observeFeedback([]*obTurn{x}, now)
	}
	if w.batches != 5 || w.slowFirst != 1 {
		t.Fatal(w.batches, w.slowFirst)
	}
	for _, reason := range []string{"slow_delete", "delete_timeout_4012", "budget_refresh"} {
		p.startup = true
		p.resetWidth(4, reason, time.Second)
		if p.startup || !p.groupRecovery {
			t.Fatal(reason)
		}
	}
}
