package workflows

import (
	"bytes"
	"encoding/json"
	"fmt"
	"time"

	cronlib "github.com/robfig/cron/v3"
)

var workflowCronParser = cronlib.NewParser(cronlib.Minute | cronlib.Hour | cronlib.Dom | cronlib.Month | cronlib.Dow | cronlib.Descriptor)

// NextWorkflowTriggerFire computes the next occurrence strictly after now.
func NextWorkflowTriggerFire(now time.Time, kind TriggerKind, configJSON json.RawMessage) (time.Time, error) {
	config := make(map[string]any)
	decoder := json.NewDecoder(bytes.NewReader(configJSON))
	decoder.UseNumber()
	if err := decoder.Decode(&config); err != nil {
		return time.Time{}, fmt.Errorf("decode trigger config: %w", err)
	}
	switch normalizeTriggerKind(kind) {
	case TriggerKindCron:
		expression := configString(config, "expression")
		if expression == "" {
			return time.Time{}, fmt.Errorf("cron expression is required")
		}
		location := time.UTC
		if timezone := configString(config, "timezone"); timezone != "" {
			loaded, err := time.LoadLocation(timezone)
			if err != nil {
				return time.Time{}, fmt.Errorf("load cron timezone %q: %w", timezone, err)
			}
			location = loaded
		}
		schedule, err := workflowCronParser.Parse(expression)
		if err != nil {
			return time.Time{}, fmt.Errorf("parse cron expression %q: %w", expression, err)
		}
		return schedule.Next(now.In(location)).UTC(), nil
	case TriggerKindInterval:
		interval, err := configPositiveInt64(config, "interval_ms")
		if err != nil {
			return time.Time{}, err
		}
		return now.UTC().Add(time.Duration(interval) * time.Millisecond), nil
	default:
		return time.Time{}, fmt.Errorf("trigger kind %q is not scheduled", kind)
	}
}

func configPositiveInt64(config map[string]any, key string) (int64, error) {
	var value int64
	switch typed := config[key].(type) {
	case json.Number:
		parsed, err := typed.Int64()
		if err != nil {
			return 0, fmt.Errorf("config.%s must be a positive integer", key)
		}
		value = parsed
	case float64:
		value = int64(typed)
	case int64:
		value = typed
	case int:
		value = int64(typed)
	default:
		return 0, fmt.Errorf("config.%s must be a positive integer", key)
	}
	if value <= 0 {
		return 0, fmt.Errorf("config.%s must be a positive integer", key)
	}
	return value, nil
}
