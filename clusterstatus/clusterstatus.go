package clusterstatus

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/Shopify/sarama"
)

type Data struct {
	OldestVersion string    `json:"oldestVersion"`
	NodesReady    bool      `json:"nodesReady"`
	CanaryRunning *bool     `json:"canaryRunning"`
	CephHealty    *bool     `json:"cephHealty"`
	InternalErr   bool      `json:"internalErr"`
	LastRun       time.Time `json:"lastRun"`
}

func (d *Data) Encode() ([]byte, error) {
	return json.Marshal(d)
}

func (d *Data) Length() int {
	b,err := d.Encode()
	if err != nil {
		return 0
	}
	return len(b)
}

func (d *Data) AllOK() bool {
	if !d.NodesReady || d.InternalErr {
		return false
	}
	if d.CanaryRunning != nil && !*d.CanaryRunning {
		return false
	}
	if d.CephHealty != nil && !*d.CephHealty {
		return false
	}

	return true
}

type Informer interface {
	SendStatus(context.Context, Data) error
	ReceiveStatus() (Data, bool)
}

type Client struct {
	producer sarama.SyncProducer
}

func New() (*Client, error) {
	config := sarama.NewConfig()
	config.Producer.Return.Successes = true
	//producer, err := sarama.NewAsyncProducer( []string{"localhost:29092"}, config )
	producer, err := sarama.NewSyncProducer([]string{"localhost:29092"}, config)
	if err != nil {
		return nil, fmt.Errorf("new producer failed: %w", err)
	}
	return &Client{producer: producer}, nil
}

func (c *Client) SendStatus(ctx context.Context, data Data) error {
	message := sarama.ProducerMessage{
		Topic:     "aura.flatcar-pauser",
		Value:     &data,
	}
	_, _, err := c.producer.SendMessage(&message)
	if err != nil {
		return fmt.Errorf("send message failed: %w", err)
	}
	return nil
}

func (c *Client) ReceiveStatus() (Data, bool) {
	return Data{}, false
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