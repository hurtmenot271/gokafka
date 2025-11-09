package main

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
)

// default encoding
var Encoding = binary.BigEndian

// init path for log dir
var logDir = filepath.Join("tmp", "GOKAFKA")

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

var MINUS_ONE = -1

var State = make(map[string]uint64) // State offset index of each client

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

func ReadTopicData(producerRequest []byte) []TopicData {
	var topic_data []TopicData

	decoder := NewDecoder(producerRequest)

	// skip transaction_id+ acks + timeout
	decoder.SkipHeader()
	decoder.offset += 1 + 2 + 4

	nbTopics := decoder.CompactArrayLen() // get topic len
	for i := 0; i < int(nbTopics); i++ {
		topicName := decoder.ReadString()
		nbPartitions := decoder.CompactArrayLen()
		var partition_data []PartitionData
		for j := 0; j < int(nbPartitions); j++ {
			index := decoder.ReadUint32()
			data := decoder.ReadBytes()

			partition_data = append(partition_data, PartitionData{index: index, recordsData: data})

		}
		topic_data = append(topic_data, TopicData{name: topicName, partition_data: partition_data})

	}
	return topic_data
}

func writeProducedRecords(topic_data []TopicData) error {
	for _, td := range topic_data {
		for _, pd := range td.partition_data {
			partitionDir := getPartitionDir(td.name, pd.index)
			err := os.MkdirAll(partitionDir, 0750) // full read write and execute mode
			fmt.Println("Writing in partition dir ", partitionDir)

			if err != nil {
				fmt.Println("Error when create topic dir", err)
				return err
			}

			Encoding.PutUint64(pd.recordsData[1:], State[td.name+string(rune(pd.index))])
			State[td.name+string(rune(pd.index))]++
			err = AppendRecord(td.name, pd.index)
			if err != nil {
				fmt.Println("Error when append record", err)
				return err

			}
			fmt.Println("produce records byte", pd.recordsData)
		}

	}
	return nil
}

func getProduceResponse(correlationID uint32, producerRequest []byte) []byte {
	topic_data := ReadTopicData(producerRequest)
	fmt.Println("topic_data", topic_data)

	err := writeProducedRecords(topic_data)
	if err != nil {
		fmt.Println("Error when opening partition file", err)
		os.Exit(1)

	}

	response := ProduceResponse{}

	encoder := NewEncoder()
	encoder.PutInt32(correlationID)
	encoder.EndStruct() // header end

	for _, td := range topic_data {
		produceTopicResponse := ProduceTopicResponse{Name: td.name}
		for _, pd := range td.partition_data {
			produceTopicResponse.ProducePartitionResponses = append(produceTopicResponse.ProducePartitionResponses, ProducePartitionResponse{Index: pd.index, LogAppendTimeMs: NowAsUnixMilli()})
		}
		response.ProduceTopicResponses = append(response.ProduceTopicResponses, produceTopicResponse)
	}
	encoder.PutCompactArrayLen(len(response.ProduceTopicResponses))

	for _, topicResp := range response.ProduceTopicResponses {
		encoder.PutString(topicResp.Name)
		encoder.PutCompactArrayLen(len(topicResp.ProducePartitionResponses))
		for _, partitionResp := range topicResp.ProducePartitionResponses {
			encoder.PutInt32(partitionResp.Index)
			encoder.PutInt16(partitionResp.ErrorCode)
			encoder.PutInt64(partitionResp.BaseOffset)
			encoder.PutInt64(partitionResp.LogAppendTimeMs)
			encoder.PutInt64(partitionResp.LogStartOffset)
			// no erros for now
			encoder.PutCompactArrayLen(len(partitionResp.RecordErrors))
			// TODO add record errros

			encoder.PutString(partitionResp.ErrorMessage)
			encoder.EndStruct()
		}
	}

	encoder.PutInt32(response.ThrottleTimeMs) // throttle_time_ms
	encoder.EndStruct()
	encoder.PutLen()
	fmt.Println(" getProduceResponse bytes : ", encoder.Bytes())
	return encoder.Bytes()
}

func handleConnection(conn net.Conn) {
	defer conn.Close() // make sure connection is close when func end

	clientAddress := conn.RemoteAddr().String()
	fmt.Printf("Connection established with %s\n", clientAddress)
	State[clientAddress] = 0 // init state for client

	for {
		// Read the Kafka request frame: first 4 bytes length, followed by payload
		lenBuf := make([]byte, 4)
		if _, err := io.ReadFull(conn, lenBuf); err != nil {
			if err != io.EOF {
				fmt.Printf("Error reading length prefix: %v\n", err)
			}
			break
		}
		reqLen := Encoding.Uint32(lenBuf)
		payload := make([]byte, reqLen)
		if _, err := io.ReadFull(conn, payload); err != nil {
			fmt.Printf("Error reading request payload: %v\n", err)
			break
		}
		// Reconstruct full buffer with length prefix for downstream parsing convenience
		buffer := append(lenBuf, payload...)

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
		// Write response back to client
		if response != nil {
			if _, err := conn.Write(response); err != nil {
				fmt.Printf("Error writing response: %v\n", err)
				break
			}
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
