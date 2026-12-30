package periodic

import (
	"testing"
	"time"
)

func TestOBFeedbackRetryRefill(t *testing.T) {
	const ms = time.Millisecond
	for _, mode := range []string{"four", "five", "cool", "only_permits", "only_receipts", "six_cool", "dense_four", "cheap", "busy", "throttle", "slow", "unknown", "gap", "failed", "legacy", "recovery", "pressure", "few", "low_wait", "no_fragment"} {
		t.Run(mode, func(t *testing.T) {
			now := time.Now()
			w := &obFeedbackWindow{batches: 10, activeSum: 25, receipts: 5, permits: 5, stages: obStageTotals{candidate: 300 * ms, beginWait: 800 * ms}}
			p := obPipeline{obRun: &obRun{feedbackTarget: 4200, eventReception: true}, width: 5, feedback: obFeedback{window: w}, issued: []*obTurn{{finished: now}}, ready: []*obTurn{{}}}
			p.lastReceipts[1] = obIOInterval{now.Add(-120 * ms), now}
			p.lastPermit = obIOInterval{now.Add(-160 * ms), now}
			switch mode {
			case "four":
				p.width = 4
			case "cool":
				p.feedback.cooldown = 1
			case "only_permits":
				p.width = 4
				w.receipts--
			case "only_receipts":
				p.feedback.cooldown = 1
				w.permits--
			case "dense_four":
				p.width = 4
				w.receipts--
				w.permits--
			case "six_cool":
				p.width = 6
				p.feedback.cooldown = 1
				w.batches = 12
				w.stages.beginWait = time.Second
				w.receipts, w.permits = 6, 6
			case "cheap":
				p.lastReceipts[1].start = now.Add(-95 * ms)
				w.stages.candidate = 200 * ms
			case "busy":
				w.activeSum = 38
			case "throttle":
				w.stages.throttle = 1
			case "slow":
				w.stages.candidate += 10
			case "unknown":
				w.stages.candidate = 0
			case "gap":
				p.issued[0].finished = time.Time{}
			case "failed":
				p.issued[0].err = ErrReceipt
			case "legacy":
				p.feedbackTarget = 0
			case "recovery":
				p.groupRecovery = true
			case "pressure":
				p.feedback.pressure = obFirstPressure
			case "few":
				w.batches = 9
				w.stages.candidate = 200 * ms
			case "low_wait":
				w.stages.beginWait -= 10
			case "no_fragment":
				w.receipts = 4
				w.permits = 4
			}
			if p.deferRefill() != (mode == "five" || mode == "four" || mode == "cool" || mode == "only_receipts") {
				t.Fatal("refill order")
			}
			if (mode == "four" || mode == "cool" || mode == "only_permits") && p.overlapPermitRead() {
				t.Fatal("read parked behind permit")
			}
			if (mode == "dense_four" || mode == "six_cool" || mode == "only_receipts") && !p.overlapPermitRead() {
				t.Fatal("lost overlap")
			}
		})
	}
}

func TestOBFeedbackRetryAlignment(t *testing.T) {
	const ms = time.Millisecond
	for _, tc := range []struct {
		name                string
		read, receipt, want time.Duration
	}{
		{"below", 24, 150, 27}, {"edge", 25, 150, 28}, {"above", 26, 150, 29},
		{"join", 30, 150, 33}, {"cap", 35, 150, 35}, {"slow", 36, 150, 0}, {"proportional", 30, 120, 30}, {"permits", 30, 150, 0}, {"receipts", 30, 150, 0}, {"cooldown", 30, 150, 0}, {"gap", 30, 150, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now()
			w := &obFeedbackWindow{batches: 10, activeSum: 25, permits: 5, receipts: 5, stages: obStageTotals{candidate: 10 * tc.read * ms, beginWait: 800 * ms}}
			p := obPipeline{obRun: &obRun{feedbackTarget: 4200}, width: 5, feedback: obFeedback{window: w}, beforeBegin: []*obTurn{{beginReady: now}}}
			p.lastPermit = obIOInterval{now.Add(-150 * ms), now}
			p.lastReceipts[1] = obIOInterval{now.Add(-tc.receipt * ms), now}
			switch tc.name {
			case "permits":
				w.receipts--
			case "receipts":
				w.permits--
			case "cooldown":
				p.feedback.cooldown = 1
			case "gap":
				p.beforeBegin[0].gapRead = true
			}
			if got := p.fiveReadGrace(); got != tc.want*ms {
				t.Fatalf("got %v want %v", got, tc.want*ms)
			}
		})
	}
}
