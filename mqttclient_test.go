package mqttclient

import (
	"testing"

	protocol "github.com/UAVMessageControll/UAV-CP"
)

func TestNewClient(t *testing.T) {
	opts := DefaultOptions("tcp://test:1883", "test")
	client, err := NewClient(opts)
	if err != nil {
		t.Fatal(err)
	}
	if client.IsConnected() {
		t.Error("should not be connected")
	}
}

func TestConnectFailNoBroker(t *testing.T) {
	opts := &Options{ClientID: "test"}
	_, err := NewClient(opts)
	if err == nil {
		t.Error("expected broker error")
	}
}

func TestPublishNotConnected(t *testing.T) {
	opts := DefaultOptions("tcp://localhost:1", "test")
	client, _ := NewClient(opts)
	msg := &protocol.ProtocolMessage{}
	err := client.Publish("test", 1, msg)
	if err == nil {
		t.Error("expected not connected")
	}
}

// Integration требует MQTT broker
func TestBasicLifecycle(t *testing.T) {
	t.Skip("requires broker")
}
