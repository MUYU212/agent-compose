package workflows

import (
	"encoding/json"
	"testing"
	"time"
)

func TestNextWorkflowTriggerFire(t *testing.T) {
	now := time.Date(2026, time.July, 14, 10, 3, 0, 0, time.UTC)

	cronNext, err := NextWorkflowTriggerFire(now, TriggerKindCron, json.RawMessage(`{"expression":"*/5 * * * *","timezone":"UTC"}`))
	if err != nil {
		t.Fatalf("NextWorkflowTriggerFire(cron) error = %v", err)
	}
	wantCron := time.Date(2026, time.July, 14, 10, 5, 0, 0, time.UTC)
	if !cronNext.Equal(wantCron) {
		t.Fatalf("cron next = %s, want %s", cronNext, wantCron)
	}

	intervalNext, err := NextWorkflowTriggerFire(now, TriggerKindInterval, json.RawMessage(`{"interval_ms":1500}`))
	if err != nil {
		t.Fatalf("NextWorkflowTriggerFire(interval) error = %v", err)
	}
	if want := now.Add(1500 * time.Millisecond); !intervalNext.Equal(want) {
		t.Fatalf("interval next = %s, want %s", intervalNext, want)
	}
}

func TestNextWorkflowTriggerFireRejectsInvalidConfig(t *testing.T) {
	now := time.Now().UTC()
	for _, test := range []struct {
		name   string
		kind   TriggerKind
		config string
	}{
		{name: "cron expression", kind: TriggerKindCron, config: `{"expression":"bad"}`},
		{name: "cron timezone", kind: TriggerKindCron, config: `{"expression":"0 * * * *","timezone":"Missing/Zone"}`},
		{name: "interval", kind: TriggerKindInterval, config: `{"interval_ms":0}`},
		{name: "not scheduled", kind: TriggerKindManual, config: `{}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := NextWorkflowTriggerFire(now, test.kind, json.RawMessage(test.config)); err == nil {
				t.Fatal("NextWorkflowTriggerFire() error = nil")
			}
		})
	}
}
