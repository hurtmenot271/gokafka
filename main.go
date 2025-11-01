package main

import (
	"encoding/binary"
	"fmt"
	"net"
	"os"
)

// default encoding
var Encoding = binary.BigEndian

// https://kafka.apache.org/protocol#protocol_api_keys
// variable should be int16
const (
	ProduceKey         = uint16(0)
	FetchKey           = uint16(1)
	MetadataKey        = uint16(3)
	OffsetFetchKey     = uint16(9)
	FindCoordinatorKey = uint16(10)
	JoinGroupKey       = uint16(11)
	HeartbeatKey       = uint16(12)
	SyncGroupKey       = uint16(14)
	APIVersionKey      = uint16(18)
	CreateTopicKey     = uint16(19)
	InitProducerIdKey  = uint16(22)
)

var State = make(map[string]uint64) // State of each client

func getApiVersionResponse(correlationID uint32) []byte {
	APIKeyVersions := APIVersionResponse{
		errorCode: uint16(0),
		apiKeys: []APIKey{
			{apiKey: ProduceKey, minVersion: 0, maxVersion: 11},
			{apiKey: FetchKey, minVersion: 12, maxVersion: 12},
			{apiKey: MetadataKey, minVersion: 0, maxVersion: 12},
			{apiKey: OffsetFetchKey, minVersion: 0, maxVersion: 9},

			{apiKey: FindCoordinatorKey, minVersion: 0, maxVersion: 6},
			{apiKey: JoinGroupKey, minVersion: 0, maxVersion: 9},
			{apiKey: HeartbeatKey, minVersion: 0, maxVersion: 4},
			{apiKey: SyncGroupKey, minVersion: 0, maxVersion: 5},
			{apiKey: APIVersionKey, minVersion: 0, maxVersion: 4},
			{apiKey: CreateTopicKey, minVersion: 0, maxVersion: 7},
			{apiKey: InitProducerIdKey, minVersion: 0, maxVersion: 5},
		},
	}
	encoder := NewEncoder()
	encoder.PutInt32(correlationID)
	encoder.PutInt16(APIKeyVersions.errorCode)
	encoder.PutInt32(uint32(len(APIKeyVersions.apiKeys)))
	for _, k := range APIKeyVersions.apiKeys {
		encoder.PutInt16(k.apiKey)
		encoder.PutInt16(k.minVersion)
		encoder.PutInt16(k.maxVersion)
	}
	encoder.PutInt32(0) // ThrottleTime
	encoder.PutLen()
	return encoder.Bytes()

}
func getProduceResponse(correlationID uint32, producerRequest []byte) []byte {
	topic_data := ReadTopicData(producerRequest)
	return make([]byte, 1024)
}

func handleConnection(conn net.Conn) {
	defer conn.Close() // make sure connection is close when func end

	clientAddress := conn.RemoteAddr().String()
	fmt.Printf("Connection established with %s\n", clientAddress)
	State[clientAddress] = 0 // init state for client

	for {
		buffer := make([]byte, 1024)
		// Read data from client sending
		_, err := conn.Read(buffer)
		if err != nil {
			if err.Error() != "EOF" {
				fmt.Printf("Error reading from connection: %v\n", err)
			}
			break
		}

		requestApikey := Encoding.Uint16(buffer[4:])
		correlationID := Encoding.Uint32(buffer[6:])
		fmt.Printf("requestApikey: %v, correlationID: %v \n\n", requestApikey, correlationID)

		var response []byte

		switch requestApikey {
		case APIVersionKey:
			response = getApiVersionResponse(correlationID)

		case ProduceKey:
			response = getProduceResponse(correlationID, buffer)
		}

	}

}

func main() {
	listener, err := net.Listen("tcp", ":9092")

	if err != nil {
		fmt.Printf("Error starting server: %v\n", err)
		os.Exit(1)
	}

	defer listener.Close()

	fmt.Println("Server is listening on port 9092")

	for {
		conn, err := listener.Accept()

		if err != nil {
			fmt.Printf("Error accepting connection: %v\n", err)
			continue // print only
		}
		go handleConnection(conn)
	}
}
