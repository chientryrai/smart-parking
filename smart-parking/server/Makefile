CXX      := g++
CXXFLAGS := -std=c++17 -O2 -Wall -Wextra -Wpedantic -pthread -I../common
LDFLAGS  := -lsqlite3

.PHONY: all clean

all: pi_server

pi_server: main.cpp ../common/protocol.h
	$(CXX) $(CXXFLAGS) main.cpp $(LDFLAGS) -o pi_server

clean:
	rm -f pi_server
