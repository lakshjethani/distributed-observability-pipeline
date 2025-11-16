package logging

import (
	"log"
	"os"
)

func Init(service string) {
	log.SetFlags(log.LstdFlags | log.LUTC | log.Lmicroseconds)
	log.SetPrefix("[" + service + "] ")
}

func Info(format string, v ...any) {
	log.Printf("INFO "+format, v...)
}

func Error(format string, v ...any) {
	log.Printf("ERROR "+format, v...)
}

func Fatal(format string, v ...any) {
	log.Printf("FATAL "+format, v...)
	os.Exit(1)
}

