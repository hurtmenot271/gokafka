package main

type APIVersionResponse struct {
	errorCode uint16
	apiKeys   []APIKey
}

type APIKey struct {
	apiKey     uint16
	minVersion uint16
	maxVersion uint16
}

type TopicData struct {
	name           string
	partition_data []PartitionData
}

type PartitionData struct {
	index       uint32
	recordsData []byte
}

type Topic struct {
	Name              string
	TopicId           [16]byte
	ErrorCode         uint16
	ErrorMessage      string
	NumPartitions     uint32
	ReplicationFactor uint16
	Configs           []Config
}

type Config struct {
	Name         string
	Value        string
	ReadOnly     bool
	ConfigSource uint8
	IsSensitive  bool
}

type ProduceTopicResponse struct {
	Name                      string
	ProducePartitionResponses []ProducePartitionResponse
}

type ProducePartitionResponse struct {
	Index           uint32
	ErrorCode       uint16
	BaseOffset      uint64
	LogAppendTimeMs uint64
	LogStartOffset  uint64
	RecordErrors    []RecordError
	ErrorMessage    string // compact nullable
}

type RecordError struct {
	BatchIndex             uint32
	BatchIndexErrorMessage string //  compact nullable
}

type ProduceResponse struct {
	ProduceTopicResponses []ProduceTopicResponse
	ThrottleTimeMs        uint32
}
