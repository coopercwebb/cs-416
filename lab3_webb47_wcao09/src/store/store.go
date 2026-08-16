package store

import (
	"fmt"
	"sync"
)

func Put(key string, value string) {
	mx.Lock()
	defer mx.Unlock()
	db[key] = value
	fmt.Printf("EXECUTED PUT %v\n", value)
}

func Get(key string) string {
	mx.Lock()
	defer mx.Unlock()
	var result = db[key]
	fmt.Printf("EXECUTED GET %v\n", result)
	return db[key]
}

var mx sync.Mutex
var db = make(map[string]string)
