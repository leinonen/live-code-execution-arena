package broker

import (
	"fmt"
	"log"
	"math"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	QueueSubmissions = "submissions"
	QueueResults     = "results"
)

func Connect(url string) (*amqp.Connection, error) {
	var conn *amqp.Connection
	var err error

	for i := 0; i < 5; i++ {
		conn, err = amqp.Dial(url)
		if err == nil {
			log.Println("connected to RabbitMQ")
			return conn, nil
		}
		delay := time.Duration(math.Pow(2, float64(i))) * time.Second
		log.Printf("RabbitMQ connection attempt %d failed: %v, retrying in %v", i+1, err, delay)
		time.Sleep(delay)
	}
	return nil, fmt.Errorf("failed to connect to RabbitMQ after 5 attempts: %w", err)
}

func DeclareQueues(ch *amqp.Channel) error {
	for _, name := range []string{QueueSubmissions, QueueResults} {
		_, err := ch.QueueDeclare(
			name,
			true,  // durable
			false, // auto-delete
			false, // exclusive
			false, // no-wait
			nil,
		)
		if err != nil {
			return fmt.Errorf("failed to declare queue %s: %w", name, err)
		}
	}
	return nil
}

func Publish(ch *amqp.Channel, queue string, body []byte) error {
	return ch.Publish(
		"",    // exchange
		queue, // routing key
		false, // mandatory
		false, // immediate
		amqp.Publishing{
			DeliveryMode: amqp.Persistent,
			ContentType:  "application/json",
			Body:         body,
		},
	)
}

func Consume(ch *amqp.Channel, queue string) (<-chan amqp.Delivery, error) {
	err := ch.Qos(1, 0, false)
	if err != nil {
		return nil, fmt.Errorf("failed to set QoS: %w", err)
	}

	msgs, err := ch.Consume(
		queue,
		"",    // consumer tag
		false, // auto-ack
		false, // exclusive
		false, // no-local
		false, // no-wait
		nil,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to consume from %s: %w", queue, err)
	}
	return msgs, nil
}
