package clientapi

import (
	store "local/store/rpc/clientStub"
)

func Put(key string, value string) {
	store.Put(key, value)
}

func Get(key string) string {
	return store.Get(key)
}
