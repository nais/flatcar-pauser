package clusterstatus

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/Shopify/sarama"
	"github.com/sirupsen/logrus"
)

type Informer interface {
	SendStatus(context.Context, Status) error
	ReceiveStatus() (Status, bool)
}

type Client struct {
	topic    string
	producer sarama.SyncProducer
	consumer sarama.Consumer
	log      *logrus.Entry
	cluster  string

	lastStatus struct {
		sync.Mutex
		data     Status
		received time.Time
	}
}

func New(bootstrapURL []string, tlsConfig *tls.Config, topic, cluster string, log *logrus.Entry) (*Client, error) {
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
		Topic: "aura.flatcar-pauser",
		Value: &data,
	}
	c.log.Infof("produce: %v", data)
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
				c.log.WithError(err).Warn("kafka message unmarshal")
			}

			c.log.Infof("consume: %v", data)
			c.log.Infof("cluster: %s, version: %s", data.Cluster, data.OldestVersion)

			if data.Cluster == c.cluster {
				c.lastStatus.Lock()
				c.lastStatus.data = data
				c.lastStatus.received = msg.Timestamp
				c.lastStatus.Unlock()
			}
		case err := <-consumer.Errors():
			c.log.WithError(err).Error("kafka consume")
		case <-ctx.Done():
			consumer.AsyncClose()
			return
		}
	}
}

//type KafkaTLS struct {
//	CAPath          string `json:"ca-path"`
//	CertificatePath string `json:"certificate-path"`
//	PrivateKeyPath  string `json:"private-key-path"`
//}
//
//type Kafka struct {
//	Brokers       []string `json:"brokers"`
//	TLS           KafkaTLS `json:"tls"`
//	Topic         string   `json:"topic"`
//	GroupIDPrefix string   `json:"group-id-prefix"`
//}
//
//func kafkaConfig(cfg *config.Config, subsystem string, callback consumer.Callback) (*consumer.Config, error) {
//	tlsConfig, err := tlsutil.TLSConfigFromFiles(
//		cfg.Kafka.TLS.CertificatePath,
//		cfg.Kafka.TLS.PrivateKeyPath,
//		cfg.Kafka.TLS.CAPath,
//	)
//	if err != nil {
//		return nil, err
//	}
//	return &consumer.Config{
//		Brokers:           cfg.Kafka.Brokers,
//		Callback:          callback,
//		GroupID:           cfg.Kafka.GroupIDPrefix + "/" + subsystem,
//		MaxProcessingTime: time.Second * 3,
//		Logger:            log.StandardLogger(),
//		RetryInterval:     time.Second * 30,
//		TlsConfig:         tlsConfig,
//		Topic:             cfg.Kafka.Topic,
//	}, nil
//}
