package gokafkaoutboxrelay_test

import (
	"fmt"

	relay "github.com/Trysac/u1302-go-kafka-outbox-relay"
)

func ExampleDeduplicator() {
	d, err := relay.NewDeduplicator(1024)
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	first, _ := d.AlreadySeen("order-42-created")
	duplicate, _ := d.AlreadySeen("order-42-created")
	fmt.Println(first, duplicate)
	// Output:
	// false true
}
