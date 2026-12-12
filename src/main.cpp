#include <iostream>
#include <cstdlib>
#include <string>
#include <cstring>
#include <unistd.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <algorithm>
#include <arpa/inet.h>
#include <netdb.h>
#include <vector>
#include <unordered_map>
#include <sys/epoll.h>
#include <chrono>
#include <deque>
#define MAX_EVENTS 10

using ll = long long;
using namespace std;
unordered_map<string, pair<string, chrono::steady_clock::time_point>> dictionary;
unordered_map<string, deque<string>> list_dictionary;
unordered_map<string, deque<pair<int, chrono::steady_clock::time_point>>> blocked_clients;

vector<string> redis_parser(string command){
	int i = command.find("\r");
	string s = command.substr(1, i-1);
	int len = stoi(s);
	vector<string>a(len);
	int pos = i+2;
	for (int j = 0; j < len; j++){
		int f = command.find("\r", pos);
		int l = stoi(command.substr(pos+1, f-pos-1));
		a[j] = command.substr(f+2, l);
		pos = f+l+4;
	}
	return a;
}

string array_output(const vector<string>& array_input){
	string str = "*" + to_string(array_input.size())+"\r\n";
	for(int i = 0; i < array_input.size(); i++){
		str += "$"+to_string(array_input[i].length()) + "\r\n" + array_input[i] + "\r\n";
	}
	return str;
}

void blocking_list(const string& key){
	auto wit = blocked_clients.find(key);
	if (wit == blocked_clients.end()){
		return;
	}
	auto lit = list_dictionary.find(key);
	auto &waiters = wit->second;
	while (!waiters.empty() && lit != list_dictionary.end() && !lit->second.empty()){
		int waiter_fd = waiters.front().first;
		chrono::steady_clock::time_point deadline = waiters.front().second;
		waiters.pop_front();
		if (chrono::steady_clock::now() > deadline){
			string timeout_reply = "*-1\r\n";
			send(waiter_fd, timeout_reply.c_str(), timeout_reply.size(), 0);
			continue;
		}
		string element = lit->second.front();
		lit->second.pop_front();
		string reply = array_output({key, element});
		send(waiter_fd, reply.c_str(), reply.size(), 0);
	}
	if (waiters.empty()){
		blocked_clients.erase(wit);
	}
	if (lit != list_dictionary.end() && lit->second.empty()){
		list_dictionary.erase(lit);
	}
}

int next_timeout_ms(){
	chrono::steady_clock::time_point deadline = chrono::steady_clock::time_point::max();
	for (auto &it:blocked_clients){
		for (auto &wait:it.second){
			if (wait.second < deadline){
				deadline = wait.second;	
			}
		}
	}
	if (deadline == chrono::steady_clock::time_point::max()){
		return -1;
	}
	else if (deadline < chrono::steady_clock::now()){
		return 0;
	}
	else{
		return int(chrono::ceil<chrono::milliseconds>(deadline - chrono::steady_clock::now()).count());
	}
}

void expire_blocked_clients(){
	auto now = chrono::steady_clock::now();
	for (auto it = blocked_clients.begin(); it != blocked_clients.end(); ){
		deque<pair<int, chrono::steady_clock::time_point>> still_waiting;
		for (auto &wait : it->second){
			if (now > wait.second){
				string timeout_reply = "*-1\r\n";
				send(wait.first, timeout_reply.c_str(), timeout_reply.size(), 0);
			}
			else{
				still_waiting.push_back(wait);
			}
		}
		it->second = still_waiting;
		if (it->second.empty()){
			it = blocked_clients.erase(it);
		}
		else{
			++it;
		}
	}
}

void remove_blocked_client(int fd){
	for (auto it = blocked_clients.begin(); it != blocked_clients.end(); ){
		deque<pair<int, chrono::steady_clock::time_point>> still_waiting;
		for (auto &wait : it->second){
			if (wait.first != fd){
				still_waiting.push_back(wait);
			}
		}
		it->second = still_waiting;
		if (it->second.empty()){
			it = blocked_clients.erase(it);
		}
		else{
			++it;
		}
	}
}

auto find_string(const string& key){
	auto it  = dictionary.find(key);
	if (it != dictionary.end() && chrono::steady_clock::now() > it->second.second){
		dictionary.erase(it);
		return dictionary.end();
	}
	else{
		return it;
	}
}

int main(int argc, char **argv) {
	// Flush after every std::cout / std::cerr
	std::cout << std::unitbuf;
	std::cerr << std::unitbuf;

	int server_fd = socket(AF_INET, SOCK_STREAM, 0);
	if (server_fd < 0) {
		std::cerr << "Failed to create server socket\n";
		return 1;
	}

	// Since the tester restarts your program quite often, setting SO_REUSEADDR
	// ensures that we don't run into 'Address already in use' errors
	int reuse = 1;
	if (setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)) < 0) {
		std::cerr << "setsockopt failed\n";
		return 1;
	}

	struct sockaddr_in server_addr;
	server_addr.sin_family = AF_INET;
	server_addr.sin_addr.s_addr = INADDR_ANY;
	server_addr.sin_port = htons(6379);

	if (bind(server_fd, (struct sockaddr *) &server_addr, sizeof(server_addr)) != 0) {
		std::cerr << "Failed to bind to port 6379\n";
		return 1;
	}

	int connection_backlog = 5;
	if (listen(server_fd, connection_backlog) != 0) {
		std::cerr << "listen failed\n";
		return 1;
	}

	struct sockaddr_in client_addr;
	socklen_t client_addr_len = sizeof(client_addr);
	std::cout << "Waiting for a client to connect...\n";

	// You can use print statements as follows for debugging, they'll be visible when running tests.
	std::cout << "Logs from your program will appear here!\n";

	int client_fd;
	char buffer[1024];
	int n;
	struct epoll_event ev, events[MAX_EVENTS];
	int nfds, epollfd;

	epollfd = epoll_create1(0);
	if (epollfd == -1) {
		perror("epoll_create1");
		exit(EXIT_FAILURE);
	}

	ev.events = EPOLLIN;
	ev.data.fd = server_fd;
	if (epoll_ctl(epollfd, EPOLL_CTL_ADD, server_fd, &ev) == -1) {
		perror("epoll_ctl: server_fd");
		exit(EXIT_FAILURE);
	}

	for (;;) {
		nfds = epoll_wait(epollfd, events, MAX_EVENTS, next_timeout_ms());
		if (nfds == -1) {
			perror("epoll_wait");
			exit(EXIT_FAILURE);
		}
		expire_blocked_clients();

		for (n = 0; n < nfds; ++n) {
			if (events[n].data.fd == server_fd) {
				client_fd = accept(server_fd,
						(struct sockaddr *) &client_addr, &client_addr_len);
				if (client_fd == -1) {
					perror("accept");
					exit(EXIT_FAILURE);
				}
				ev.events = EPOLLIN;
				ev.data.fd = client_fd;
				if (epoll_ctl(epollfd, EPOLL_CTL_ADD, client_fd,
							&ev) == -1) {
					perror("epoll_ctl: client_fd");
					exit(EXIT_FAILURE);
				}
			} else {
				int x = events[n].data.fd;
				int bytes_received = recv(x, buffer, sizeof(buffer), 0);
				if (bytes_received <= 0){
					remove_blocked_client(x);
					epoll_ctl(epollfd, EPOLL_CTL_DEL, x, nullptr);
					close(x);
					continue;
				}
				string bytes_string = string(buffer, bytes_received);
				vector<string> a = redis_parser(bytes_string);
				string a0 = a[0];
				for (int i = 0; i < a0.length(); i++){
					a0[i] = tolower(a0[i]);
				}
				if (a0 == "ping"){
					const char *response = "+PONG\r\n";
					send(x, response, strlen(response), 0);
				}
				else if (a0 == "echo"){
					string response = "$" + to_string(a[1].length()) + "\r\n" + a[1] + "\r\n";
					send(x, response.c_str(), response.size(), 0);
				}
				else if (a0 == "set"){
					chrono::steady_clock::time_point deadline = chrono::steady_clock::time_point::max();
				if (a.size() > 3){
					string opt = a[3];
					for (int i = 0; i < opt.length(); i++){
						opt[i] = tolower(opt[i]);
					}
					if (opt == "px"){
						deadline = chrono::steady_clock::now()+chrono::milliseconds(stoll(a[4]));
					}
				}
					dictionary[a[1]]={a[2], deadline};
					const char *response = "+OK\r\n";
					send(x, response, strlen(response), 0);
				}

				else if (a0 == "get"){
					auto it = find_string(a[1]);
					if (it != dictionary.end()){
						if (chrono::steady_clock::now() > it->second.second){
							string response = "$" + to_string(it->second.first.length()) + "\r\n" + it->second.first + "\r\n";
							send(x, response.c_str(), response.size(), 0);
						}
						else{
							string response = "$-1\r\n";
							send(x, response.c_str(), response.size(), 0);
						}
					}
					else{
						string response = "$-1\r\n";
						send(x, response.c_str(), response.size(), 0);
					}
				}
				else if (a0 == "rpush"){
					auto &lst = list_dictionary[a[1]];
					for (int i = 2; i < a.size(); i++){
						lst.push_back(a[i]);
					}
					string response = ":" + to_string(lst.size()) + "\r\n";
					blocking_list(a[1]);
					send(x, response.c_str(), response.size(), 0);
				}
				else if(a0 == "lrange"){
					auto it = list_dictionary.find(a[1]);
					if (it != list_dictionary.end()){
						vector<string> input;
						int len = it->second.size();
						int start = stoi(a[2]);
						int stop = stoi(a[3]);
						if (start<0){
							start += len;
							if (start<0){
								start = 0;
							}
						}
						if (stop<0){
							stop += len;
						}
						if (stop >= len){
							stop = len - 1;
						}
						for(int i = start; i<= stop; i++){
								input.push_back(it->second[i]);
							}
						string output = array_output(input);
						send(x, output.c_str(), output.size(), 0);
					}
					else{
						send(x, array_output({}).c_str(), array_output({}).size(), 0);
					}
				}
				else if(a0 == "lpush"){
					auto &lst = list_dictionary[a[1]];
					for (int i = 2; i < a.size(); i++){
						lst.push_front(a[i]);
					}
					string response = ":" + to_string(lst.size()) + "\r\n";
					blocking_list(a[1]);
					send(x, response.c_str(), response.size(), 0);
				}
				else if(a0 == "llen"){
					auto it = list_dictionary.find(a[1]);
					if(it != list_dictionary.end()){
						string response = ":"+to_string(it->second.size())+"\r\n";
						send(x, response.c_str(), response.size(), 0);
					}
					else{
						string response = ":0\r\n";
						send(x, response.c_str(), response.size(), 0);
					}
				}
				else if(a0 == "lpop"){
					auto it = list_dictionary.find(a[1]);
					if(it == list_dictionary.end() || it->second.size() == 0){
						string response = "$-1\r\n";
						send(x, response.c_str(), response.size(), 0);
					}
					else{
						vector <string> input;
						if (a.size()>2){
							int pop_count = stoi(a[2]);
							pop_count = min(pop_count, (int)it->second.size());
							for(int i = 0; i < pop_count; i++){
								input.push_back(it->second[0]);
								it->second.pop_front();					
							}
							string response = array_output(input);
							if(it->second.size()==0){
								list_dictionary.erase(it);
							}
							send(x, response.c_str(), response.size(), 0);
						}
						else{
							string response = "$"+to_string(it->second[0].size())+"\r\n"+it->second[0]+"\r\n";
							it->second.pop_front();
							if(it->second.size()==0){
								list_dictionary.erase(it);
							}
							send(x, response.c_str(), response.size(), 0);
						}
					}
				}
				else if(a0 == "blpop"){
					auto it = list_dictionary.find(a[1]);
					if (it != list_dictionary.end() && it->second.size()>0){
						string response = array_output({a[1], it->second[0]});
						it->second.pop_front();
						if(it->second.size()==0){
							list_dictionary.erase(it);
						}
						send(x, response.c_str(), response.size(), 0);					
					}
					else{
						chrono::steady_clock::time_point deadline = chrono::steady_clock::time_point::max();
						if(stod(a[2]) != 0){
							deadline = chrono::steady_clock::now() + chrono::milliseconds((ll)(stod(a[2]) * 1000));
						}
						blocked_clients[a[1]].push_back({x, deadline});
					}
				}
				else if(a0 == "incr"){
					auto it = find_string(a[1]);
					chrono::steady_clock::time_point deadline = chrono::steady_clock::time_point::max();
					if (it == dictionary.end()){
						dictionary[a[1]] = {"1", deadline};
						string response = ":1\r\n";
						send(x, response.c_str(), response.size(), 0);
					}
					else{
						int check = 0;
						ll val = 0;
						try{
							size_t pos;
							ll val  = stoll(it->second.first, &pos);
							if (pos == it->second.first.size()){
								check = 1;
							}
						}
						catch (...){
							check = 0;
						}
						if (check == 0){
							string response = "-ERR value is not an integer or out of range\r\n";
							send(x, response.c_str(), response.size(), 0);
						}
						else{
							val++;
							it->second.first = to_string(val);
							string response = ":" + to_string(val) + "\r\n";
							send(x, response.c_str(), response.size(), 0);
						}
					}
				}
			}
		}	
	}
	close(server_fd);
	return 0;
}
