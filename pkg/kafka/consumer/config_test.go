package consumer

import "testing"

func TestConfigValid(t *testing.T) {
	cfg := Config{
		Brokers:       []string{"localhost:9092"},
		ConsumerGroup: "test",
		OffsetPolicy:  "earliest",
	}
	if err := cfg.Valid(); err != nil {
		t.Fatalf("expected valid config, got: %v", err)
	}
}

func TestConfigValidMissingRequired(t *testing.T) {
	cfg := Config{OffsetPolicy: "latest"} // brokers/group 누락
	if err := cfg.Valid(); err == nil {
		t.Fatal("expected validation error for missing required fields")
	}
}

func TestConfigDefaults(t *testing.T) {
	cfg := Config{}
	if cfg.workers() <= 0 {
		t.Fatalf("workers() should default to a positive value, got %d", cfg.workers())
	}
	if cfg.queueSize() != DefaultQueueSize {
		t.Fatalf("queueSize() should default to %d, got %d", DefaultQueueSize, cfg.queueSize())
	}
	if cfg.version() != DefaultKafkaVersion {
		t.Fatalf("version() should default to %s, got %s", DefaultKafkaVersion, cfg.version())
	}
}

func TestConfigSarama(t *testing.T) {
	cfg := Config{
		Brokers:       []string{"localhost:9092"},
		ConsumerGroup: "test",
		OffsetPolicy:  "earliest",
	}
	saramaCfg, err := cfg.Sarama()
	if err != nil {
		t.Fatalf("Sarama() failed: %v", err)
	}
	if saramaCfg.ClientID == "" {
		t.Fatal("ClientID should be set")
	}
}
