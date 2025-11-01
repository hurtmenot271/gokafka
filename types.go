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
