package core

import (
	"bufio"
	"fmt"
	"log"
	"os"
)

type EventType byte

type TransactionType string

const (
	_           EventType = iota
	EventDelete           = iota
	EventPut
	EventRead
)
const (
	FILE TransactionType = "file"
	DB   TransactionType = "db"
)

type Event struct {
	Sequence  uint64
	EventType EventType
	Key       string
	Value     string
}

type TransactionLogger interface {
	WriteDelete(key string)
	WritePut(key, value string)
	WriteGet(key, value string)
	Err() <-chan error
	ReadEvents() (<-chan Event, <-chan error)
	Run()
}

type FileTransactionLogger struct {
	events       chan<- Event // write only channel receives events
	errors       <-chan error
	lastSequence uint64
	file         *os.File
}

func NewFileTransactionLogger(filename string) (TransactionLogger, error) {
	file, err := os.OpenFile(filename, os.O_RDWR|os.O_APPEND|os.O_CREATE, 0755)
	if err != nil {
		return nil, fmt.Errorf("Cannot open transaction log file %w: ", err)
	}
	return &FileTransactionLogger{file: file}, nil
}

func (l *FileTransactionLogger) Run() {
	/*
		buffered channels , they are asynchronous and we could give them capacity
		the capacity is about how many events that channel could send before blocking the sender. if the cannel reach it's capacity for example it has pushed 16 event type of `Event` then the sender would be block unless other receivers get some from the channel then that would remove and the pipe would be open for new event sending
	*/
	events := make(chan Event, 16)
	l.events = events

	errors := make(chan error, 1)
	l.errors = errors
	/*
		go anonymous function are be like func() {...}()
		the `go` keyword is used for making that function run as goroutine
	*/
	go func() {
		/*
			this for loop is listening to events from  events
			this for loop is like while that dose not have condition
			this would be run forever listing to the events
		*/
		for e := range events {
			// incrementing the sequence number
			l.lastSequence++
			/*
				 the printf function signature is
				 func Fprintf(w io.Writer, format string, a ...any) (n int, err error)
				 this function receive anything that implemented `io.writer` like file,buffers,network and ..
				 format string  a string that contains the %d %t and ..
				 the "%d\t%d\t%s\t%s\n" would be format:
				 	- d is for integer in decimal
					- s is for string
					\t is tab char
					\n for new line

			*/
			_, err := fmt.Fprintf(
				l.file,
				"%d\t%d\t%s\t%s\n",
				l.lastSequence, e.EventType, e.Key, e.Value,
			)
			/*
				if encounters any error would send error to it's channel and then close the function
			*/
			if err != nil {
				errors <- err
				return
			}
		}
	}()
}

func (l *FileTransactionLogger) WritePut(key, value string) {
	l.events <- Event{
		EventType: EventPut,
		Key:       key,
		Value:     value,
	}
}

func (l *FileTransactionLogger) WriteGet(key, value string) {
	l.events <- Event{
		EventType: EventRead,
		Key:       key,
		Value:     value,
	}
}

func (l *FileTransactionLogger) WriteDelete(key string) {
	l.events <- Event{
		EventType: EventDelete,
		Key:       key,
	}
}

func (l *FileTransactionLogger) Err() <-chan error {
	return l.errors
}

/*
	important note about channels : readonly channels are type which the caller can only receive from it but cant not send into that any data and that
	is created by `<-chan`
*/

/*
	a method of FileTransactionLogger, returns 2 channel  , a readonly channel of Evens and a ready only channel of  error
		this method uses bufio which is convenient for parsing text without reading the whole file in memory
		in the implementation 2 channels are created to broadcast the result to out world since the goroutines can not comminucate with outer world
		then we would use channels to brodcast it
		this method start bg goroutine that read file by line
		defer class are used to close the channel at the end of function call when the goroutine has finished
			withe line variable we got  last line read with the scanner then with help of fmt.Sscanf() we read formatted text from a string
			this means that this expect that log be the format we give it . the formatted string is like this "%d\t%d\t%s\t%s\n" this expect 4 values with tabs ending with new line
				what is the & here?
					& is the address-of operator in go , the Sscanf needs pointers so it can wite the parsed values directly into variables
*/

func (l *FileTransactionLogger) ReadEvents() (<-chan Event, <-chan error) {
	scanner := bufio.NewScanner(l.file)
	outEvent := make(chan Event)
	outError := make(chan error)

	go func() {
		var e Event

		defer close(outEvent)
		defer close(outError)

		for scanner.Scan() {
			line := scanner.Text()

			_, err := fmt.Sscanf(line, "%d\t%d\t%s\t%s\n", &e.Sequence, &e.EventType, &e.Key, &e.Value)

			if err != nil {
				outError <- fmt.Errorf("input parse error : %w", err)
				return
			}
			if l.lastSequence >= e.Sequence {
				outError <- fmt.Errorf("transaction numbers out of sequence")
				return
			}
			l.lastSequence = e.Sequence
			outEvent <- e
		}
		err := scanner.Err()
		if err != nil {
			outError <- fmt.Errorf("transaction log read failure : %w", err)
			return
		}
	}()
	return outEvent, outError
}

var DbLogger TransactionLogger

func InitializeFileTransactionLogger(optType ...TransactionType) error {
	var err error
	var logger TransactionLogger
	transactionType := FILE

	if len(optType) > 0 {
		transactionType = optType[0]
	}

	switch transactionType {
	case DB:
		log.Printf("connecting to db ...")
		logger, err = NewPostgresTransactionLogger(PostgresDBPrams{
			dbName:   "transactions_db",
			host:     "localhost",
			user:     "postgres",
			password: "password",
		})
		log.Printf("connected to db ...")

		break
	case FILE:
		logger, err = NewFileTransactionLogger("db.log")
		break

	default:
		logger, err = NewFileTransactionLogger("db.log")
	}

	if err != nil {
		return fmt.Errorf("failed to create event logger : %w/", err)
	}

	events, errors := logger.ReadEvents()
	//default value setting
	e, ok := Event{}, true

	for ok && err == nil {
		select {
		case err, ok = <-errors:
		case e, ok = <-events:
			switch e.EventType {
			case EventRead:
				_, err = Get(e.Key)
			case EventDelete:
				err = Delete(e.Key)
			case EventPut:
				err = Put(e.Key, e.Value)
			}
		}
	}
	logger.Run()
	DbLogger = logger
	return err
}
