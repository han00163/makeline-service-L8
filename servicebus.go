package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/rand"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
)

const (
	// Up to this many orders are taken from the queue per /order/fetch call.
	maxMessagesPerFetch = 10
	// How long to wait for messages before answering with what we have.
	// Without this limit an empty queue would make /order/fetch hang.
	receiveWaitTime = 3 * time.Second
	// Time allowed for completing or abandoning messages.
	settleTimeout = 10 * time.Second
)

var (
	sbMutex  sync.Mutex
	sbClient *azservicebus.Client
)

// getServiceBusClient creates the Service Bus client once and reuses it.
// It signs in with DefaultAzureCredential: workload identity in AKS,
// or your `az login` when testing locally. No connection string is needed.
func getServiceBusClient() (*azservicebus.Client, error) {
	sbMutex.Lock()
	defer sbMutex.Unlock()

	if sbClient != nil {
		return sbClient, nil
	}

	namespace := os.Getenv("AZURE_SERVICEBUS_FULLYQUALIFIEDNAMESPACE")
	if namespace == "" {
		namespace = os.Getenv("ORDER_QUEUE_HOSTNAME")
	}
	if namespace == "" {
		return nil, errors.New("ORDER_QUEUE_HOSTNAME is not set (e.g. mynamespace.servicebus.windows.net)")
	}

	cred, err := azidentity.NewDefaultAzureCredential(nil)
	if err != nil {
		return nil, fmt.Errorf("failed to get an Azure credential: %w", err)
	}

	client, err := azservicebus.NewClient(namespace, cred, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create Service Bus client: %w", err)
	}

	log.Printf("Created Service Bus client for %s", namespace)
	sbClient = client
	return sbClient, nil
}

// receiveAndSaveOrders takes waiting orders from the Service Bus queue and saves
// them to the database.
//
// It uses peek-lock: a received message is only locked, not removed. The
// message is completed (removed) only after the order is safely in the
// database. If saving fails, the messages are abandoned so Service Bus
// delivers them again later; no order is lost.
func receiveAndSaveOrders(repo OrderRepo) error {
	queueName := os.Getenv("ORDER_QUEUE_NAME")
	if queueName == "" {
		return errors.New("ORDER_QUEUE_NAME is not set")
	}

	client, err := getServiceBusClient()
	if err != nil {
		return err
	}

	receiver, err := client.NewReceiverForQueue(queueName, nil) // peek-lock is the default
	if err != nil {
		return fmt.Errorf("failed to create receiver: %w", err)
	}
	defer receiver.Close(context.Background())

	// Wait at most receiveWaitTime for messages.
	receiveCtx, cancel := context.WithTimeout(context.Background(), receiveWaitTime)
	defer cancel()

	messages, err := receiver.ReceiveMessages(receiveCtx, maxMessagesPerFetch, nil)
	if err != nil && !errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("failed to receive messages: %w", err)
	}
	if len(messages) == 0 {
		log.Printf("No new orders in the queue")
		return nil
	}

	settleCtx, cancelSettle := context.WithTimeout(context.Background(), settleTimeout)
	defer cancelSettle()

	var orders []Order
	var accepted []*azservicebus.ReceivedMessage

	for _, message := range messages {
		order, err := parseOrderMessage(message)
		if err != nil {
			// A message that can never be parsed would otherwise come back forever.
			// Move it to the dead-letter queue so it can be inspected.
			log.Printf("Invalid order message %s, moving it to the dead-letter queue: %s", message.MessageID, err)
			reason := "InvalidOrderJSON"
			description := err.Error()
			if dlErr := receiver.DeadLetterMessage(settleCtx, message, &azservicebus.DeadLetterOptions{
				Reason:           &reason,
				ErrorDescription: &description,
			}); dlErr != nil {
				log.Printf("Failed to dead-letter message %s: %s", message.MessageID, dlErr)
			}
			continue
		}
		orders = append(orders, order)
		accepted = append(accepted, message)
	}

	if len(orders) == 0 {
		return nil
	}

	// Save first...
	if err := repo.InsertOrders(orders); err != nil {
		for _, message := range accepted {
			if abErr := receiver.AbandonMessage(settleCtx, message, nil); abErr != nil {
				log.Printf("Failed to abandon message %s: %s", message.MessageID, abErr)
			}
		}
		return fmt.Errorf("failed to save orders, they will be delivered again: %w", err)
	}

	// ...then complete, so the messages are removed from the queue.
	for _, message := range accepted {
		if err := receiver.CompleteMessage(settleCtx, message, nil); err != nil {
			// The order is saved, but the message may be delivered again (possible duplicate).
			log.Printf("Saved order but failed to complete message %s: %s", message.MessageID, err)
		}
	}

	log.Printf("Received and saved %d orders", len(orders))
	return nil
}

// parseOrderMessage reads an order from a Service Bus message.
func parseOrderMessage(message *azservicebus.ReceivedMessage) (Order, error) {
	data := message.Body

	// order-service sends the order JSON wrapped in a JSON string ("{\"customerId\":...}").
	// Unwrap it first. A plain JSON object (e.g. sent from Service Bus Explorer) is used as is.
	var wrapped string
	if err := json.Unmarshal(data, &wrapped); err == nil {
		data = []byte(wrapped)
	}

	var order Order
	if err := json.Unmarshal(data, &order); err != nil {
		return Order{}, err
	}

	// Temporary ID, only used by the MongoDB and Cosmos DB repos.
	// Azure SQL ignores it and assigns its own order_id.
	order.OrderID = strconv.Itoa(rand.Intn(100000))
	order.Status = Pending

	// placedAt should come from order-service. If it is missing (older
	// order-service or a manual test message), fall back to the time the
	// message entered the queue.
	if order.PlacedAt.IsZero() {
		if message.EnqueuedTime != nil {
			order.PlacedAt = message.EnqueuedTime.UTC()
		} else {
			order.PlacedAt = time.Now().UTC()
		}
	}

	return order, nil
}
