package main

import (
	"fmt"
	"log-processor/consumer" 
	"os"
	"os/signal"
	"syscall"
	"time"
)

const (
	kafkaBroker = "localhost:9092" 
	kafkaTopic  = "log-stream"
)

func main() {
	fmt.Println("Starting Kafka Processor...")

	
	// go func() {
	// 	err := producer.RunProducer(kafkaBroker, kafkaTopic)
	// 	if err != nil {
	// 		fmt.Printf("Producer error: %v\n", err)
	// 	}
	// }()

	time.Sleep(2 * time.Second) 

	
	consumerGroup := "my-consumer-group" 
	go func() {
		err := consumer.RunConsumer(kafkaBroker, kafkaTopic, consumerGroup)
		if err != nil {
			fmt.Printf("Consumer error: %v\n", err)
		}
	}()

	
	sigchan := make(chan os.Signal, 1)
	signal.Notify(sigchan, syscall.SIGINT, syscall.SIGTERM)
	<-sigchan
	fmt.Println("Shutting down Kafka Processor...")
}