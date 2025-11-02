MYDEFS = -g -Wall -std=c++11 -DLOCALHOST=\"127.0.0.1\"

pa5: pa5.cpp my_socket.cpp my_readwrite.cpp my_timestamp.cpp my_socket.h my_readwrite.h my_timestamp.h
	g++ ${MYDEFS} -o pa5 pa5.cpp my_socket.cpp my_readwrite.cpp my_timestamp.cpp -pthread

clean:
	rm -f *.o pa5
