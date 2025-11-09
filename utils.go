package main

import (
	"bufio"
	"os"
	"path/filepath"
	"strconv"
)

// TODO should return time now
func NowAsUnixMilli() uint64 {
	return uint64(MINUS_ONE)
}

const FIRST_SEGMENT_FILE = "00000000000000000000" // initial file nme

func getPartitionDir(topic string, partition uint32) string {
	return filepath.Join(logDir, topic+"-", strconv.Itoa(int(partition)))
}

func getLastLine(filename string) (string, error) {
	file, err := os.Open(filename)
	if err != nil {
		return "", err
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)

	var lastLine string

	for scanner.Scan() {
		lastLine = scanner.Text()
	}
	if err := scanner.Err(); err != nil {
		return "", err
	}
	return lastLine, nil
}

func getSegmentFile(topic string, partition uint32) string {
	return filepath.Join(getPartitionDir(topic, partition), FIRST_SEGMENT_FILE+".log")
}

func getIndexFile(topic string, partition uint32) string {
	return filepath.Join(getPartitionDir(topic, partition), FIRST_SEGMENT_FILE+".index")
}
