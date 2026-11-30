package clusterstatus

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/IBM/sarama"
)

type Informer interface {
	SendStatus(context.Context, Status) error
	ReceiveStatus() (Status, bool)
}

type Client struct {
	topic    string
	producer sarama.SyncProducer
	consumer sarama.Consumer
	log      *slog.Logger
	cluster  string

	lastStatus struct {
		sync.Mutex
		data     Status
		received time.Time
	}
}

func New(bootstrapURL []string, tlsConfig *tls.Config, topic, cluster string, log *slog.Logger) (*Client, error) {
	config := sarama.NewConfig()
	config.Net.TLS.Enable = tlsConfig != nil
	config.Net.TLS.Config = tlsConfig
	config.Version = sarama.V2_6_0_0
	config.Producer.Return.Successes = true
	config.ClientID, _ = os.Hostname()

	producer, err := sarama.NewSyncProducer(bootstrapURL, config)
	if err != nil {
		return nil, fmt.Errorf("new producer failed: %w", err)
	}

	consumer, err := sarama.NewConsumer(bootstrapURL, config)
	if err != nil {
		return nil, fmt.Errorf("new consumer failed: %w", err)
	}
	return &Client{
		producer: producer,
		consumer: consumer,
		topic:    topic,
		cluster:  cluster,
		log:      log,
	}, nil
}

func (c *Client) SendStatus(ctx context.Context, data Status) error {
	message := sarama.ProducerMessage{
		Topic: "nais.flatcar-pauser",
		Value: &data,
	}
	c.log.Info("produce", slog.Any("status", data))
	_, _, err := c.producer.SendMessage(&message)
	if err != nil {
		return fmt.Errorf("send message failed: %w", err)
	}
	return nil
}

func (c *Client) ReceiveStatus() (Status, bool) {
	c.lastStatus.Lock()
	defer c.lastStatus.Unlock()

	if c.lastStatus.received.IsZero() || c.lastStatus.received.Before(time.Now().Add(-30*time.Minute)) {
		return Status{}, false
	}

	return c.lastStatus.data, true
}

func (c *Client) Start(ctx context.Context) error {
	consumer, err := c.consumer.ConsumePartition(c.topic, 0, sarama.OffsetNewest)
	if err != nil {
		return err
	}

	go c.consume(ctx, consumer)
	return nil
}

func (c *Client) consume(ctx context.Context, consumer sarama.PartitionConsumer) {
	for {
		select {
		case msg := <-consumer.Messages():
			var data Status
			if err := json.Unmarshal(msg.Value, &data); err != nil {
				c.log.Warn("kafka message unmarshal", "error", err)
			}

			c.log.Info("consume", slog.Any("status", data))

			if data.Cluster == c.cluster {
				c.lastStatus.Lock()
				c.lastStatus.data = data
				c.lastStatus.received = msg.Timestamp
				c.lastStatus.Unlock()
			}
		case err := <-consumer.Errors():
			c.log.Error("kafka consume", "error", err)
		case <-ctx.Done():
			consumer.AsyncClose()
			return
		}
	}
}
