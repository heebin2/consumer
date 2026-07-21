package config

import (
	"testing"

	"github.com/heebin2/consumer/pkg/phase"
)

func TestReadAllPhases(t *testing.T) {
	for _, p := range []phase.Phase{phase.Local, phase.Dev} {
		cfg, err := Read(p)
		if err != nil {
			t.Fatalf("Read(%s) failed: %v", p, err)
		}
		if cfg.App.Name == "" {
			t.Fatalf("Read(%s): app.name empty", p)
		}
		if len(cfg.Consumer.Brokers) == 0 {
			t.Fatalf("Read(%s): consumer.brokers empty", p)
		}
		if cfg.Topics.Order == "" || cfg.Topics.Payment == "" || cfg.Topics.Shipment == "" {
			t.Fatalf("Read(%s): topics not fully set", p)
		}
	}
}
