package main

import (
	"io"
	"log"
	"net/http"

	"github.com/Abolfazl-MI/keystore/core"

	"github.com/gorilla/mux"

	_ "github.com/lib/pq"
)

func storeHandleRead(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	key := vars["key"]
	value, err := core.Get(key)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	core.DbLogger.WriteGet(key, value)
	w.Write([]byte(value))
}

func storeHandlePut(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	key := vars["key"]
	value, err := io.ReadAll(r.Body)
	defer r.Body.Close()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	err = core.Put(key, string(value))
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	core.DbLogger.WritePut(key, string(value))
	w.WriteHeader(http.StatusCreated)
}

func storeHandleDelete(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	key := vars["key"]
	err := core.Delete(key)
	core.DbLogger.WriteDelete(key)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	} else {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("Success"))
	}
}

func main() {
	err := core.InitializeFileTransactionLogger(core.DB)
	if err != nil {
		panic(err)
	}
	router := mux.NewRouter()
	router.HandleFunc("/v1/{key}", storeHandleRead).Methods("GET")
	router.HandleFunc("/v1/{key}", storeHandlePut).Methods("PUT")
	router.HandleFunc("/v1/{key}", storeHandleDelete).Methods("DELETE")
	log.Fatal(http.ListenAndServe(":12334", router))
}
