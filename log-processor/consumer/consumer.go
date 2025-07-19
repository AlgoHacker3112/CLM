package consumer

import (
	"fmt"
	"github.com/confluentinc/confluent-kafka-go/kafka"
	"os"
	"os/signal"
	"syscall"
	"time"
)

// RunConsumer consumes messages from a Kafka topic and processes them.
func RunConsumer(broker, topic, groupID string) error {
	c, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers": broker,
		"group.id":          groupID,
		"auto.offset.reset": "earliest", // Start consuming from the beginning if no offset is stored
	})
	
	if err != nil {
		return fmt.Errorf("failed to create consumer: %w", err)
	}
	defer c.Close()

	fmt.Printf("Consumer started, subscribing to topic '%s' in group '%s'...\n", topic, groupID)

	err = c.SubscribeTopics([]string{topic}, nil)
	if err != nil {
		return fmt.Errorf("failed to subscribe to topic: %w", err)
	}

	sigchan := make(chan os.Signal, 1)
	signal.Notify(sigchan, syscall.SIGINT, syscall.SIGTERM)

	run := true
	for run == true {
		select {
		case sig := <-sigchan:
			fmt.Printf("Caught signal %v: terminating\n", sig)
			run = false
		default:
			msg, err := c.ReadMessage(time.Second) // Read message with a timeout
			if err == nil {
				fmt.Printf("Message on %s: %s\n", msg.TopicPartition, string(msg.Value))
				// --- Your Kafka Processing Logic Goes Here ---
				//
				// Example:
				// - Parse the message (e.g., JSON, Avro)
				// - Perform some business logic
				// - Store in a database
				// - Publish a new message to another Kafka topic
				// - Call an external API
				//
				// For demonstration, let's just acknowledge after 100ms
				time.Sleep(100 * time.Millisecond)

				// Commit the offset manually if auto.commit.enable is false
				// _, err = c.CommitMessage(msg)
				// if err != nil {
				//     fmt.Printf("Error committing offset: %v\n", err)
				// }

			} else if err.(kafka.Error).Code() != kafka.ErrTimedOut {
				// Errors other than timeout
				fmt.Printf("Consumer error: %v (%v)\n", err, msg)
			}
		}
	}

	fmt.Println("Consumer finished.")
	return nil
}