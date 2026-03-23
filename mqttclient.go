// Package mqttclient provides MQTT client wrapper for UAS protocol messages.
package mqttclient

import (
	"context"
	"crypto/tls"
	"fmt"
	"strings"
	"sync"
	"time"

	protocol "github.com/UAVMessageControll/UAV-CP"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

// Options configures MQTT client.
type Options struct {
	BrokerURL            string
	ClientID             string
	Username             string
	Password             string
	TLSConfig            *tls.Config
	ConnectTimeout       time.Duration
	KeepAlive            time.Duration
	CleanStart           bool
	AutoReconnect        bool
	MaxReconnectInterval time.Duration
	OnConnect            func()
	OnConnectionLost     func(error)
}

// DefaultOptions - дефолтные настройки.
func DefaultOptions(brokerURL, clientID string) *Options {
	return &Options{
		BrokerURL:            brokerURL,
		ClientID:             clientID,
		ConnectTimeout:       30 * time.Second,
		KeepAlive:            60 * time.Second,
		CleanStart:           true,
		AutoReconnect:        true,
		MaxReconnectInterval: 1 * time.Minute,
	}
}

// Client - MQTT клиент с поддержкой protocol.ProtocolMessage.
type Client struct {
	opts   *Options
	client mqtt.Client
	mu     sync.RWMutex
	subs   map[string]mqtt.MessageHandler // topic -> paho handler (for resubscribe)
	log    func(format string, v ...interface{})
}

// NewClient создает клиент (не подключается).
func NewClient(opts *Options) (*Client, error) {
	if opts.BrokerURL == "" || opts.ClientID == "" {
		return nil, fmt.Errorf("brokerURL и clientID обязательны")
	}
	c := &Client{
		opts: opts,
		subs: make(map[string]mqtt.MessageHandler),
		log: func(format string, v ...interface{}) {
			fmt.Printf(format, v...)
		},
	}
	return c, nil
}

// Connect - подключается с таймаутом.
func (c *Client) Connect(ctx context.Context) error {
	opts := mqtt.NewClientOptions().
		AddBroker(c.opts.BrokerURL).
		SetClientID(c.opts.ClientID).
		SetUsername(c.opts.Username).
		SetPassword(c.opts.Password).
		SetCleanSession(c.opts.CleanStart).
		SetKeepAlive(c.opts.KeepAlive).
		SetAutoReconnect(c.opts.AutoReconnect)
	if c.opts.MaxReconnectInterval > 0 {
		opts.SetMaxReconnectInterval(c.opts.MaxReconnectInterval)
	}
	if c.opts.TLSConfig != nil {
		opts.SetTLSConfig(c.opts.TLSConfig)
	} else if strings.HasPrefix(c.opts.BrokerURL, "tls://") || strings.HasPrefix(c.opts.BrokerURL, "ssl://") {
		opts.SetTLSConfig(&tls.Config{InsecureSkipVerify: false})
	}

	opts.OnConnect = c.onConnect
	opts.OnConnectionLost = c.onConnectionLost

	c.client = mqtt.NewClient(opts)
	token := c.client.Connect()
	select {
	case <-token.Done():
		if err := token.Error(); err != nil {
			return fmt.Errorf("connect failed: %w", err)
		}
	case <-ctx.Done():
		return ctx.Err()
	}
	return nil
}

func (c *Client) onConnect(client mqtt.Client) {
	c.log("connected to %s", c.opts.BrokerURL)
	if c.opts.OnConnect != nil {
		c.opts.OnConnect()
	}
	// Resubscribe
	c.mu.RLock()
	for topic, handler := range c.subs {
		client.Subscribe(topic, 1, handler)
	}
	c.mu.RUnlock()
}

func (c *Client) onConnectionLost(client mqtt.Client, reason error) {
	c.log("connection lost: %v", reason)
	if c.opts.OnConnectionLost != nil {
		c.opts.OnConnectionLost(reason)
	}
}

// Publish - публикует сериализованное сообщение.
func (c *Client) Publish(topic string, qos byte, msg *protocol.ProtocolMessage) error {
	if !c.IsConnected() {
		return fmt.Errorf("not connected")
	}
	data, err := msg.Marshal()
	if err != nil {
		return err
	}
	token := c.client.Publish(topic, qos, false, data)
	token.Wait()
	return token.Error()
}

// Subscribe - подписка с handler для ProtocolMessage.
func (c *Client) Subscribe(topic string, qos byte, handler func(*protocol.ProtocolMessage)) error {
	if !c.IsConnected() {
		return fmt.Errorf("not connected")
	}
	pahoHandler := func(client mqtt.Client, msg mqtt.Message) {
		payload := msg.Payload()
		pm := &protocol.ProtocolMessage{}
		if err := pm.Unmarshal(payload); err != nil {
			c.log("unmarshal error: %v", err)
			return
		}
		handler(pm)
	}
	token := c.client.Subscribe(topic, qos, pahoHandler)
	token.Wait()
	if err := token.Error(); err != nil {
		return fmt.Errorf("subscribe %s failed: %w", topic, err)
	}
	c.mu.Lock()
	c.subs[topic] = pahoHandler
	c.mu.Unlock()
	return nil
}

// Unsubscribe - отписка.
func (c *Client) Unsubscribe(topic string) error {
	token := c.client.Unsubscribe(topic)
	token.Wait()
	err := token.Error()
	if err == nil {
		c.mu.Lock()
		delete(c.subs, topic)
		c.mu.Unlock()
	}
	return err
}

// IsConnected - статус.
func (c *Client) IsConnected() bool {
	return c.client != nil && c.client.IsConnected()
}

// Close - закрытие.
func (c *Client) Close() error {
	if c.client != nil && c.IsConnected() {
		c.client.Disconnect(250)
	}
	return nil
}
