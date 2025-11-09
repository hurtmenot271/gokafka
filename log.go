package main

import (
	"io"
	"os"
)

func getLastOffset(topic string, partition uint32) (uint32, error) {
	indexFile, err := os.OpenFile(getIndexFile(topic, partition), os.O_RDONLY|os.O_CREATE, 0644)

	if err != nil {
		return 0, err
	}

	defer indexFile.Close()

	stat, _ := indexFile.Stat()
	indexFileSize := stat.Size()
	// read the last byte which has the last offset
	var lastOffset = uint32(MINUS_ONE)
	if indexFileSize >= 8 {
		buffer := make([]byte, 4)
		indexFile.Seek(-8, io.SeekEnd)
		_, err := indexFile.Read(buffer)
		if err != nil {
			return 0, err
		}
		lastOffset = Encoding.Uint32(buffer)
	}

	return lastOffset, nil
}

func AppendRecord(topic string, partitionIndex uint32) error {
	segmentFile, err := os.OpenFile(getSegmentFile(topic, partitionIndex), os.O_APPEND|os.O_WRONLY|os.O_CREATE, 0644)
	if err != nil {
		return err
	}
	defer segmentFile.Close()

	return nil

}
