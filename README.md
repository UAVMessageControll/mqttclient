# MQTT Client for UAS Protocol

**Use go.work** for multi-module:
```
go work init
go work use ./protocol ./mqttclient
cd mqttclient
go mod tidy
go build
go test -v
```

**Структура/методы**: см. предыдущую версию.

**Пример main.go** (test):
```go
// test/main_test.go in mqttclient
func Example() {
	opts := mqttclient.DefaultOptions("tcp://localhost:1883", "uas-1")
	client, _ := mqttclient.NewClient(opts)
	ctx, _ := context.WithTimeout(context.Background(), 5*time.Second)
	client.Connect(ctx)
	
	// Dynamic telemetry
	client.Subscribe("region/+/drone/+/#", 1, func(msg *protocol.ProtocolMessage) {
		fmt.Printf("Recv: %s\n", msg)
	})
	
	client.Publish("region/eu/drone1/cmd", 1, &protocol.ProtocolMessage{MsgType: 1 /*CMD*/})
}
```

**Topics примеры**:
- `/region/eu/drone1/telemetry` → MsgType 0x03
- `/region/+/drone/+/#` → wildcard для всех

Production-ready!
