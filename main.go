package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/Azure/go-amqp"
	"github.com/joho/godotenv"
)

const (
	brokerHost = "miniServer.local"
	amqpPort   = "5672"
	amqpUser   = "javierito"
	queueName  = "hello-amqp-spring"
)

func main() {
	_ = godotenv.Load()
	amqpPass := os.Getenv("PASS")
	if amqpPass == "" {
		log.Fatal("AMQP_PASS missing")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	conn, err := amqp.Dial(ctx,
		fmt.Sprintf("amqp://%s:%s@%s:%s", amqpUser, amqpPass,brokerHost, amqpPort),
		nil,
	)
	if err != nil {
		log.Fatalf("Dialing AMQP failed: %v", err)
	}
	defer conn.Close()

	session, err := conn.NewSession(ctx, nil)
	if err != nil {
		log.Fatalf("Creating session failed: %v", err)
	}

	// TODO:entender esta mierda
	receiver, err := session.NewReceiver(ctx,
		queueName,
		&amqp.ReceiverOptions{
			Credit: 10,
			Name: "javierito-consumer-link",
		},
	)
	if err != nil {
		log.Fatalf("Creating receiver failed: %v", err)
	}
	defer receiver.Close(ctx)

	log.Printf("Successfully connected to Artemis and listening on queue: %s", queueName)

	for {
		msg, err := receiver.Receive(context.Background(), nil) 
		if err != nil {
			log.Printf("Error receiving message (may be timeout): %v", err)
			time.Sleep(1 * time.Second)
			continue
		}

		fmt.Printf("Received message: %s\n", msg.Value)

		err = receiver.AcceptMessage(context.Background(), msg)
		fmt.Println("Acknowledged!")
		if err != nil {
			log.Printf("Error acknowledging message: %v", err)
		}
	}
}