/* C++ standard includes */
#include <iostream>
#include <iomanip>
#include <string>
#include <fstream>
#include <sstream>
#include <map>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#include <thread>
#include <memory>
#include <mutex>
#include <queue>
#include <condition_variable>
#include <algorithm>
#include <cstdlib>
#include <chrono>
#include <functional>
#include <atomic>
#include <unistd.h>
#include <set>
#include <sys/time.h>

using namespace std;

/* C system includes */
#include <arpa/inet.h>
#include <netdb.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <errno.h>
#include <stdio.h>
#include <string.h>
#include <signal.h>

/* local includes */
#include "my_socket.h"
#include "my_readwrite.h"
#include "my_timestamp.h"

class Timer {
public:
    Timer(int seconds,function<void()> callback)
        :_seconds(seconds),_ticks(seconds*10),_callback(move(callback)),_cancelled(false){}
    ~Timer(){
        cancel();
        join();
    }

    void start(){
        _ticks.store(_seconds*10);
        _cancelled.store(false);
        _thread=thread([this](){
            while(_ticks-->0){
                this_thread::sleep_for(chrono::milliseconds(100));
                if(_cancelled.load())
                    return;
            }
            if(!_cancelled.load())
                _callback();
        });
    }

    void cancel(){
        _cancelled.store(true);
    }

    void join(){
        if(_thread.joinable())
            _thread.join();
    }

    void restart(){
        cancel();
        join();
    }

private:
    int _seconds;
    atomic<int> _ticks;
    function<void()> _callback;
    atomic<bool> _cancelled;
    thread _thread;
};

enum class EventType {PONG,TTLZERO,TIMEOUT,RDTACK};

struct Event {
    EventType type;
    string sesid;
    string from;
    timeval timestamp;
    int seq;
    int app;
};

queue<Event> eventQueue;
mutex eventMutex;
condition_variable eventCV;

class EchoJob {
public:
    int job_number;
    string peer_nodeid;
    string message;
};

queue<EchoJob> echo_srv_q;
mutex echo_srv_m;
condition_variable echo_srv_cv;

queue<string> echo_cli_q;
mutex echo_cli_m;
condition_variable echo_cli_cv;

void push_event(const Event&e){
    lock_guard<mutex> lg(eventMutex);
    eventQueue.push(e);
    eventCV.notify_one();
}

Event wait_event(){
    unique_lock<mutex> ul(eventMutex);
    eventCV.wait(ul,[]{return !eventQueue.empty();});
    Event e=eventQueue.front();
    eventQueue.pop();
    return e;
}

static void initiate_LSUPDATE_flood(int reason);
static void build_sp_tree();
static void udt_send(const string& dst,int ttl,const string& sesid,const string& udtType);

int logSAYHELLO=0;
int logLSUPDATE=0;
int logUCASTAPP=0;
bool log_to_file=false;
ostream* mylog=nullptr;
static ofstream myfile;

int listen_socket_fd=-1;
int next_connection_number=1;
mutex m;
vector<shared_ptr<class Connection>> connection_list;

string self_nodeid;
string self_origin_start_time;

vector<string> my_neighbors;
int neighbor_retry_interval=4;
int max_ttl=5;
int msg_lifetime=60;

unordered_map<string,string> ls_message_cache;
atomic<bool> echo_srv_running{true};

class Node {
public:
    string nodeid;
    string origin_start_time;
    string link_state;
    vector<string> neighbors;
    int level;
    shared_ptr<Node> pred;
    Node():level(-1){}
};

map<string,shared_ptr<Node>> adjacency_list;

void GetObjID(string node_id,const char* obj_category,string& hexstring_of_unique_obj_id,string& origin_start_time){
    static unsigned long seq_no=1UL;
    static int first_time=1;
    static timeval node_start_time;
    static char origin_start_time_buf[18];
    char hexstringbuf_of_unique_obj_id[80];
    if(first_time){
        gettimeofday(&node_start_time,nullptr);
        snprintf(origin_start_time_buf,sizeof(origin_start_time_buf),"%010d.%06d",(int)node_start_time.tv_sec,(int)node_start_time.tv_usec);
        first_time=0;
    }
    seq_no++;
    timeval now;
    gettimeofday(&now,nullptr);
    snprintf(hexstringbuf_of_unique_obj_id,sizeof(hexstringbuf_of_unique_obj_id),
             "%s_%1ld_%010d.%06d",
             node_id.c_str(),(long)seq_no,(int)now.tv_sec,(int)now.tv_usec);
    hexstring_of_unique_obj_id=hexstringbuf_of_unique_obj_id;
    origin_start_time=origin_start_time_buf;
}

string shortMessageID(const string& messageID){
    size_t first=messageID.find('*');
    if(first==string::npos)return messageID;
    size_t second=messageID.find('*',first+1);
    if(second==string::npos)return messageID;
    return messageID.substr(0,second);
}

map<string,map<string,string>> parse_config(const string& filename){
    map<string,map<string,string>> config;
    ifstream infile(filename);
    if(!infile)exit(1);
    string line,current_section;
    while(getline(infile,line)){
        line.erase(remove(line.begin(),line.end(),'\r'),line.end());
        if(line.empty()||line[0]=='#'||line[0]==';')continue;
        if(line.front()=='['&&line.back()==']'){
            current_section=line.substr(1,line.size()-2);
            continue;
        }
        size_t pos=line.find('=');
        if(pos==string::npos)continue;
        string key=line.substr(0,pos),value=line.substr(pos+1);
        auto trim=[&](string& s){
            size_t st=s.find_first_not_of(" \t"),en=s.find_last_not_of(" \t");
            if(st==string::npos){s.clear();return;}
            s=s.substr(st,en-st+1);
        };
        trim(key);
        trim(value);
        config[current_section][key]=value;
    }
    return config;
}

void WriteLogLine(const string& msg){
    string logmsg="["+get_timestamp_now()+"] "+msg;
    if(log_to_file){
        *mylog<<logmsg<<"\n";
        mylog->flush();
    } else {
        cout<<logmsg<<"\n";
        cout.flush();
        cout<<self_nodeid<<"> "<<flush;
    }
}

void WriteSayHello(const string& msg){
    string logmsg="["+get_timestamp_now()+"] "+msg;
    if(logSAYHELLO){
        *mylog<<logmsg<<"\n";
        mylog->flush();
    } else {
        cout<<logmsg<<"\n";
        cout.flush();
        cout<<self_nodeid<<"> "<<flush;
    }
}

void WriteLSUpdate(const string& msg){
    string logmsg="["+get_timestamp_now()+"] "+msg;
    if(logLSUPDATE){
        *mylog<<logmsg<<"\n";
        mylog->flush();
    } else {
        cout<<logmsg<<"\n";
        cout.flush();
        cout<<self_nodeid<<"> "<<flush;
    }
}

static void WriteUCASTAPP_RDT(bool incoming,char action,const string& nbr,int ttl,const string& msgid,const string& src,const string& dst,int seq,int app,int clen,char ch){
    string ts=get_timestamp_now();
    string shortts=ts.substr(16);
    string sid=shortMessageID(msgid);
    ostringstream oss;
    oss<<'{'<<shortts<<"} "<<action<<" UCASTAPP "<<nbr<<' '<<ttl<<" - "<<clen<<" {"<<sid<<"} "<<src<<' '<<dst<<' '<<2<<' '<<seq<<' ';
    if(app==0)oss<<"- ";else oss<<app<<' ';
    oss<<clen<<' ';
    if(clen==1&&ch=='\n')oss<<"\\n";else oss<<ch;
    if(logUCASTAPP){
        *mylog<<oss.str()<<"\n";
        mylog->flush();
    } else {
        cout<<oss.str()<<"\n";
        cout.flush();
        cout<<self_nodeid<<"> "<<flush;
    }
}

static void WriteUCASTAPP_RDTACK(char direction,const string& nbr,int ttl,const string& msgid,const string& src,const string& dst,int seq,int app){
    string ts=get_timestamp_now();
    string shortts=ts.substr(16);
    string sid=shortMessageID(msgid);
    ostringstream oss;
    oss<<'{'<<shortts<<"} "<<direction<<" UCASTAPP "<<nbr<<' '<<ttl<<" - "<<21<<" {"<<sid<<"} "<<src<<' '<<dst<<' '<<1<<' '<<"353UDT/1.0 RDTACK "<<seq<<' '<<app;
    if(logUCASTAPP){
        *mylog<<oss.str()<<"\n";
        mylog->flush();
    } else {
        cout<<oss.str()<<"\n";
        cout.flush();
        cout<<self_nodeid<<"> "<<flush;
    }
}

void WriteUCASTAPP(const string& msg){
    string ts=get_timestamp_now();
    string shortts=ts.substr(16);
    string logmsg="{" + shortts + "} " + msg;
    if(logUCASTAPP){
        *mylog<<logmsg<<"\n";
        mylog->flush();
    } else {
        cout<<logmsg<<"\n";
        cout.flush();
        cout<<self_nodeid<<"> "<<flush;
    }
}

class Message {
public:
    string raw_message;
    vector<string> header_lines;
    int content_length=0;
    string protocol;
    string msg_type;
    map<string,string> headers;
    string msg_body;
};

int read_n_bytes(int socket_fd,char* buf,int X){
    int total_read=0;
    while(total_read<X){
        int r=read(socket_fd,buf+total_read,X-total_read);
        if(r<0){
            if(errno==EINTR)continue;
            return -1;
        }
        if(r==0)return -1;
        total_read+=r;
    }
    return 0;
}

shared_ptr<Message> read_353NET_message(int socket_fd){
    auto msg=make_shared<Message>();
    ostringstream raw;
    while(true){
        string line;
        int n=read_a_line(socket_fd,line);
        if(n<0)return nullptr;
        msg->header_lines.push_back(line);
        raw<<line;
        if(!line.empty()&&line.back()!='\n')raw<<"\r\n";
        if(line=="\r\n"||line=="\n")break;
    }
    if(msg->header_lines.empty())return nullptr;
    string first_line=msg->header_lines[0];
    while(!first_line.empty()&&(first_line.back()=='\r'||first_line.back()=='\n'))
        first_line.pop_back();
    {
        istringstream iss(first_line);
        iss>>msg->protocol>>msg->msg_type;
    }
    for(size_t i=1;i<msg->header_lines.size();++i){
        string hl=msg->header_lines[i];
        while(!hl.empty()&&(hl.back()=='\r'||hl.back()=='\n'))hl.pop_back();
        if(hl.empty())continue;
        size_t colon=hl.find(':');
        if(colon!=string::npos){
            string key=hl.substr(0,colon);
            string val=hl.substr(colon+1);
            while(!val.empty()&&(val.front()==' '||val.front()=='\t'))val.erase(0,1);
            while(!val.empty()&&(val.back()==' '||val.back()=='\r'||val.back()=='\n'))val.pop_back();
            msg->headers[key]=val;
            if(key=="Content-Length")msg->content_length=stoi(val);
        }
    }
    if(msg->content_length>0){
        vector<char> buf(msg->content_length);
        if(read_n_bytes(socket_fd,buf.data(),msg->content_length)<0)return nullptr;
        msg->msg_body.assign(buf.begin(),buf.end());
        raw.write(buf.data(),msg->content_length);
    }
    msg->raw_message=raw.str();
    return msg;
}

class Connection {
public:
    int conn_number=-1;
    int socket_fd=-1;
    int orig_socket_fd=-1;
    int bytes_sent=0;
    int response_body_length=0;
    string neighbor_nodeid;
    bool lsupdateSent=false;
    shared_ptr<thread> read_thread_ptr;
    shared_ptr<thread> write_thread_ptr;
    shared_ptr<mutex> m;
    shared_ptr<condition_variable> cv;
    queue<shared_ptr<Message>> q;

    void add_work(shared_ptr<Message> msg){
        lock_guard<mutex> lock(*m);
        q.push(msg);
        cv->notify_all();
    }

    shared_ptr<Message> wait_for_work(){
        unique_lock<mutex> lock(*m);
        while(q.empty())cv->wait(lock);
        auto msg=q.front();
        q.pop();
        return msg;
    }
};

queue<shared_ptr<Connection>> reaperQueue;
mutex reaperMutex;
condition_variable reaperCV;

void reaper_add_work(shared_ptr<Connection> conn){
    lock_guard<mutex> lock(reaperMutex);
    reaperQueue.push(conn);
    reaperCV.notify_one();
}

shared_ptr<Connection> reaper_wait_for_work(){
    unique_lock<mutex> lock(reaperMutex);
    while(reaperQueue.empty())reaperCV.wait(lock);
    auto conn=reaperQueue.front();
    reaperQueue.pop();
    return conn;
}

void reaper_thread(){
    while(true){
        auto conn=reaper_wait_for_work();
        if(!conn)break;
        if(conn->read_thread_ptr&&conn->read_thread_ptr->joinable())
            conn->read_thread_ptr->join();
        m.lock();
        WriteLogLine("Reaper thread joining with socket-reading thread");
        shutdown(conn->orig_socket_fd,SHUT_RDWR);
        close(conn->orig_socket_fd);
        for(auto it=connection_list.begin();it!=connection_list.end();++it){
            if((*it)->conn_number==conn->conn_number){
                connection_list.erase(it);
                break;
            }
        }
        m.unlock();
    }
    while(true){
        shared_ptr<Connection> c2;
        m.lock();
        if(connection_list.empty()){m.unlock();break;}
        c2=connection_list.front();
        m.unlock();
        if(c2->read_thread_ptr&&c2->read_thread_ptr->joinable())
            c2->read_thread_ptr->join();
        m.lock();
        WriteLogLine("Reaper thread joining with socket-reading thread");
        shutdown(c2->orig_socket_fd,SHUT_RDWR);
        close(c2->orig_socket_fd);
        for(auto it=connection_list.begin();it!=connection_list.end();++it){
            if((*it)->conn_number==c2->conn_number){
                connection_list.erase(it);
                break;
            }
        }
        m.unlock();
    }
}

void netgraph_command(){
    lock_guard<mutex> lock(m);
    auto it=adjacency_list.find(self_nodeid);
    if(it==adjacency_list.end()){
        auto selfN=make_shared<Node>();
        selfN->nodeid=self_nodeid;
        adjacency_list[self_nodeid]=selfN;
    }
    adjacency_list[self_nodeid]->neighbors.clear();
    for(auto& conn:connection_list)
        if(!conn->neighbor_nodeid.empty())
            adjacency_list[self_nodeid]->neighbors.push_back(conn->neighbor_nodeid);

    for(auto& kv:adjacency_list){
        kv.second->level=-1;
        kv.second->pred=nullptr;
    }

    queue<string> q;
    adjacency_list[self_nodeid]->level=0;
    q.push(self_nodeid);
    unordered_set<string> visited{self_nodeid};

    while(!q.empty()){
        string cur=q.front();
        q.pop();
        for(auto& nbr:adjacency_list[cur]->neighbors){
            if(!visited.count(nbr)&&adjacency_list.count(nbr)){
                visited.insert(nbr);
                adjacency_list[nbr]->level=adjacency_list[cur]->level+1;
                adjacency_list[nbr]->pred=adjacency_list[cur];
                q.push(nbr);
            }
        }
    }

    vector<string> to_remove;
    for(auto& kv:adjacency_list)
        if(!visited.count(kv.first))
            to_remove.push_back(kv.first);
    for(auto& id:to_remove)
        adjacency_list.erase(id);

    if(adjacency_list[self_nodeid]->neighbors.empty()){
        cout<<self_nodeid<<" has no active neighbors\n";
    } else {
        for(auto& kv:adjacency_list){
            cout<<kv.first<<": ";
            bool first=true;
            for(auto& nbr:kv.second->neighbors){
                if(!first)cout<<",";
                cout<<nbr;
                first=false;
            }
            cout<<"\n";
        }
    }
}

void build_sp_tree(){
    if(adjacency_list.find(self_nodeid)==adjacency_list.end()){
        auto selfN=make_shared<Node>();
        selfN->nodeid=self_nodeid;
        adjacency_list[self_nodeid]=selfN;
    }
    adjacency_list[self_nodeid]->neighbors.clear();
    for(auto& conn:connection_list)
        if(!conn->neighbor_nodeid.empty())
            adjacency_list[self_nodeid]->neighbors.push_back(conn->neighbor_nodeid);

    for(auto& kv:adjacency_list){
        kv.second->level=-1;
        kv.second->pred=nullptr;
    }

    queue<string> q;
    adjacency_list[self_nodeid]->level=0;
    q.push(self_nodeid);
    unordered_set<string> visited{self_nodeid};

    while(!q.empty()){
        string u=q.front();
        q.pop();
        for(auto& v:adjacency_list[u]->neighbors){
            if(!visited.count(v)&&adjacency_list.count(v)){
                visited.insert(v);
                adjacency_list[v]->level=adjacency_list[u]->level+1;
                adjacency_list[v]->pred=adjacency_list[u];
                q.push(v);
            }
        }
    }

    vector<string> to_remove;
    for(auto& kv:adjacency_list)
        if(!visited.count(kv.first))
            to_remove.push_back(kv.first);
    for(auto& id:to_remove)
        adjacency_list.erase(id);
}

void udt_send(const string& dst,int ttl,const string& sesid,const string& udtType){
    string body="353UDT/1.0 "+udtType+" "+sesid;
    int len=body.size();
    string msgid,ost;
    GetObjID(self_nodeid,"msg",msgid,ost);
    ostringstream hdr;
    hdr<<"353NET/1.0 UCASTAPP\r\n"<<"TTL: "<<ttl<<"\r\n"<<"Flood: 0\r\n"
      <<"MessageID: "<<msgid<<"\r\n"<<"From: "<<self_nodeid<<"\r\n"
      <<"To: "<<dst<<"\r\n"<<"Next-Layer: 1\r\n"
      <<"Content-Length: "<<len<<"\r\n"<<"\r\n";
    string raw=hdr.str()+body;
    string sid=shortMessageID(msgid);
    ostringstream lm;
    lm<<"i UCASTAPP "<<dst<<" "<<ttl<<" 0 "<<len<<" {"
      <<sid<<"} "<<self_nodeid<<" "<<dst<<" 1 "<<body;
    WriteUCASTAPP(lm.str());
    build_sp_tree();
    auto itHop=adjacency_list.find(dst);
    if(itHop==adjacency_list.end())return;
    auto hop=itHop->second;
    while(hop->pred&&hop->pred->nodeid!=self_nodeid)hop=hop->pred;
    string nextHop=hop->nodeid;
    for(auto& c:connection_list){
        if(c->neighbor_nodeid==nextHop){
            auto m=make_shared<Message>();
            m->raw_message=raw;
            c->add_work(m);
            break;
        }
    }
}

struct RDT30_State {
    string peer_nodeid;
    int seq_no=0;
    int app_no=0;
    string sndpkt;
    string msg_received;
};

struct FlowKey {
    string src;
    int app;
    string dst;
    bool operator==(const FlowKey&o)const{
        return src==o.src&&app==o.app&&dst==o.dst;
    }
};

struct FlowKeyHash {
    size_t operator()(const FlowKey&k)const{
        return hash<string>()(k.src)^((hash<int>()(k.app)<<1))^((hash<string>()(k.dst)<<2));
    }
};

static unordered_map<FlowKey,RDT30_State,FlowKeyHash> rdt_recv_sessions;
static RDT30_State* active_sender_state=nullptr;

static string make_rdtdata_body(int seq,int app,char ch){
    ostringstream oss;
    oss<<"353UDT/1.0 RDTDATA\r\n"<<"Seq-Number: "<<seq<<"\r\n"
      <<"RDT-App-Number: "<<app<<"\r\n"<<"RDT-Content-Length: 1\r\n"
      <<"\r\n"<<ch;
    return oss.str();
}

static string make_rdtack_body(int seq,int app){
    ostringstream oss;
    oss<<"353UDT/1.0 RDTACK "<<seq<<' '<<app;
    return oss.str();
}

static bool parse_rdtdata(const string& body,int& seq,int& app,char& ch){
    if(body.rfind("353UDT/1.0 RDTDATA",0)!=0)return false;
    istringstream iss(body);
    string line;
    getline(iss,line);
    getline(iss,line);
    if(line.rfind("Seq-Number:",0)!=0)return false;
    seq=stoi(line.substr(11));
    getline(iss,line);
    if(line.rfind("RDT-App-Number:",0)!=0)return false;
    app=stoi(line.substr(16));
    getline(iss,line);
    if(line.rfind("RDT-Content-Length:",0)!=0)return false;
    int len=stoi(line.substr(20));
    getline(iss,line);
    ch=0;
    if(len==1)iss.get(ch);
    return true;
}

static bool parse_rdtack(const string& body,int& seq,int& app){
    if(body.rfind("353UDT/1.0 RDTACK",0)!=0)return false;
    istringstream iss(body);
    string proto,typ;
    iss>>proto>>typ>>seq>>app;
    return true;
}

static void send_ucastapp_raw(const string& dst,int ttl,const string& payload,const string& orig_from=self_nodeid,char log_tag='i'){
    build_sp_tree();
    string nextHop=dst;
    auto it=adjacency_list.find(dst);
    if(it!=adjacency_list.end()){
        auto hop=it->second;
        while(hop->pred&&hop->pred->nodeid!=self_nodeid)hop=hop->pred;
        nextHop=hop->nodeid;
    }
    string msgid,ost;
    GetObjID(self_nodeid,"msg",msgid,ost);
    ostringstream hdr;
    hdr<<"353NET/1.0 UCASTAPP\r\n"<<"TTL: "<<ttl<<"\r\n"
      <<"Flood: 0\r\n"<<"MessageID: "<<msgid<<"\r\n"
      <<"From: "<<orig_from<<"\r\n"<<"To: "<<dst<<"\r\n"
      <<"Next-Layer: 1\r\n"<<"Content-Length: "<<payload.size()<<"\r\n\r\n";
    string raw=hdr.str()+payload;
    for(auto& c:connection_list)
        if(c->neighbor_nodeid==nextHop){
            auto m=make_shared<Message>();
            m->raw_message=raw;
            c->add_work(m);
            break;
        }
    if(payload.rfind("353UDT/1.0 RDTDATA",0)==0){
        int seq,app; char ch;
        parse_rdtdata(payload,seq,app,ch);
        WriteUCASTAPP_RDT(true,log_tag,nextHop,ttl,msgid,self_nodeid,dst,seq,app,1,ch);
    } else if(payload.rfind("353UDT/1.0 RDTACK",0)==0){
        int seq,app;
        parse_rdtack(payload,seq,app);
        WriteUCASTAPP_RDTACK(log_tag,nextHop,ttl,msgid,self_nodeid,dst,seq,app);
    }
}

static void rdt_send(const string& target,string line,int app_no=0,bool announce=true){
    if(target==self_nodeid){
        cout<<"Cannot use rdtsend command to send message to yourself\n";
        return;
    }
    build_sp_tree();
    if(adjacency_list.find(target)==adjacency_list.end()){
        cout<<target<<" is not reachable\n";
        return;
    }
    if(line.empty()||line.back()!='\n')line.push_back('\n');
    RDT30_State st;
    st.peer_nodeid=target;
    st.app_no=app_no;
    active_sender_state=&st;
    for(char ch:line){
        st.sndpkt=make_rdtdata_body(st.seq_no,app_no,ch);
        bool sent_and_acked=false;
        Timer t(msg_lifetime,[&]{
            Event ev;ev.type=EventType::TIMEOUT;ev.sesid="";
            push_event(ev);
        });
        while(!sent_and_acked){
            send_ucastapp_raw(target,max_ttl,st.sndpkt,self_nodeid,'i');
            timeval start;
            gettimeofday(&start,nullptr);
            t.start();
            bool waiting=true;
            while(waiting){
                Event ev=wait_event();
                if(ev.type==EventType::RDTACK&&ev.from==target&&ev.seq==st.seq_no){
                    t.cancel();
                    t.join();
                    waiting=false;
                    sent_and_acked=true;
                } else if(ev.type==EventType::TIMEOUT&&ev.sesid.empty()){
                    t.join();
                    cout<<"RDT sender timeout for Seq-Number: "<<st.seq_no<<" and RDT-App-Number: "<<app_no<<endl;
                    t.restart();
                    waiting=false;
                }
            }
            timeval now;
            gettimeofday(&now,nullptr);
            double elapsed=(now.tv_sec-start.tv_sec)+(now.tv_usec-start.tv_usec)/1e6;
            if(elapsed<1.0)
                this_thread::sleep_for(chrono::microseconds((int)((1.0-elapsed)*1e6)));
        }
        st.seq_no^=1;
    }
    if(announce){
        cout<<"rdtsend: '"<<line.substr(0,line.size()-1)<<"' to "<<target<<" have been sent and acknowledged\n";
        cout.flush();
    }
    active_sender_state=nullptr;
}

static EchoJob wait_echo_job(){
    unique_lock<mutex> ul(echo_srv_m);
    while(echo_srv_running&&echo_srv_q.empty())
        echo_srv_cv.wait_for(ul,chrono::milliseconds(100));
    if(!echo_srv_running&&echo_srv_q.empty())
        return EchoJob{};
    EchoJob j=echo_srv_q.front();
    echo_srv_q.pop();
    return j;
}

static string rdt_receive_a_line(const string& peer,int appnum){
    unique_lock<mutex> ul(echo_cli_m);
    echo_cli_cv.wait(ul,[]{return !echo_cli_q.empty();});
    string s=echo_cli_q.front();
    echo_cli_q.pop();
    return s;
}

static void echo_server_main(){
    while(echo_srv_running){
        EchoJob job=wait_echo_job();
        if(!echo_srv_running)break;
        rdt_send(job.peer_nodeid,job.message,99,false);
    }
}

static void initiate_LSUPDATE_flood(int reason){
    lock_guard<mutex> lock(m);
    ostringstream nbrs;
    bool first=true;
    for(auto& conn:connection_list)
        if(!conn->neighbor_nodeid.empty()){
            if(!first)nbrs<<",";
            nbrs<<conn->neighbor_nodeid;
            first=false;
        }
    string link_state_str=nbrs.str();
    string msg_id,tmp;
    GetObjID(self_nodeid,"msg",msg_id,tmp);
    ostringstream oss;
    oss<<"353NET/1.0 LSUPDATE\r\n"<<"TTL: "<<max_ttl<<"\r\n"
      <<"Flood: 1; reason="<<reason<<"\r\n"
      <<"MessageID: "<<msg_id<<"\r\n"
      <<"From: "<<self_nodeid<<"\r\n"
      <<"OriginStartTime: "<<self_origin_start_time<<"\r\n"
      <<"Content-Length: "<<link_state_str.size()<<"\r\n"
      <<"\r\n"<<link_state_str;
    string lsupdate_str=oss.str();
    string shortID=shortMessageID(msg_id);
    for(auto& conn:connection_list){
        if(!conn->neighbor_nodeid.empty()){
            ostringstream logLine;
            logLine<<"i LSUPDATE "<<conn->neighbor_nodeid<<" "<<max_ttl
                   <<" F "<<link_state_str.size()<<" {"<<shortID<<"} "
                   <<self_origin_start_time<<" "<<self_nodeid<<" ("<<link_state_str<<")";
            WriteLSUpdate(logLine.str());
            auto msg=make_shared<Message>();
            msg->raw_message=lsupdate_str;
            conn->add_work(msg);
        }
    }
}

void write_to_client(shared_ptr<Connection> c){
    while(true){
        auto msg=c->wait_for_work();
        if(!msg)break;
        string messageStr=msg->raw_message;
        if(messageStr.rfind("353NET/1.0 SAYHELLO",0)==0){
            WriteSayHello("i SAYHELLO "+c->neighbor_nodeid+" 1 - 0");
        }
        for(size_t i=0;i<messageStr.size();++i){
            lock_guard<mutex> lk(*c->m);
            int bw=better_write(c->socket_fd,&messageStr[i],1);
            if(bw<0)break;
        }
    }
    WriteLogLine("Socket-writing thread terminated");
}

void read_from_client(shared_ptr<Connection> c){
    bool duplicateConn=false;
    while(true){
        auto msg=read_353NET_message(c->socket_fd);
        if(!msg)break;
        if(msg->protocol!="353NET/1.0")break;
        if(msg->msg_type=="SAYHELLO"){
            if(msg->headers.find("From")==msg->headers.end())break;
            string remoteNodeID=msg->headers["From"];
            WriteSayHello("r SAYHELLO "+remoteNodeID+" 1 - 0");
            {
                lock_guard<mutex> lock(m);
                for(auto& conn2:connection_list){
                    if(conn2.get()!=c.get()&&!conn2->neighbor_nodeid.empty()
                       &&conn2->neighbor_nodeid==remoteNodeID){
                        duplicateConn=true;
                        break;
                    }
                }
            }
            if(duplicateConn){
                if(self_nodeid<remoteNodeID)break;
                else continue;
            }
            if(c->neighbor_nodeid.empty()){
                c->neighbor_nodeid=remoteNodeID;
                ostringstream oss;
                oss<<"353NET/1.0 SAYHELLO\r\nFrom: "<<self_nodeid<<"\r\nContent-Length: 0\r\n\r\n";
                auto reply=make_shared<Message>();
                reply->raw_message=oss.str();
                c->add_work(reply);
                if(!c->lsupdateSent)c->lsupdateSent=true;
            }
            initiate_LSUPDATE_flood(1);
        } else if(msg->msg_type=="LSUPDATE"){
            int ttl=msg->headers.count("TTL")?stoi(msg->headers["TTL"]):0;
            int flood=stoi(msg->headers.count("Flood")?msg->headers["Flood"]:"0");
            string messageID=msg->headers["MessageID"];
            string fromNode=msg->headers["From"];
            string originStart=msg->headers["OriginStartTime"];
            int content_length=msg->content_length;
            string shortID=shortMessageID(messageID);
            {
                ostringstream logLine;
                logLine<<"r LSUPDATE "<<c->neighbor_nodeid<<' '<<ttl<<' '
                       <<(flood==1?'F':'-')<<' '<<content_length<<" {"
                       <<shortID<<"} "<<originStart<<' '<<fromNode<<" ("<<msg->msg_body<<')';
                WriteLSUpdate(logLine.str());
            }
            if(ls_message_cache.find(messageID)==ls_message_cache.end()){
                ls_message_cache[messageID]=c->neighbor_nodeid;
                if(flood==1&&ttl>1){
                    int newTTL=ttl-1;
                    ostringstream oss;
                    oss<<"353NET/1.0 LSUPDATE\r\nTTL: "<<newTTL<<"\r\nFlood: "<<flood
                       <<"\r\nMessageID: "<<messageID<<"\r\nFrom: "<<fromNode
                       <<"\r\nOriginStartTime: "<<originStart<<"\r\nContent-Length: "
                       <<content_length<<"\r\n\r\n"<<msg->msg_body;
                    string fwd=oss.str();
                    lock_guard<mutex> lk(m);
                    for(auto& conn2:connection_list){
                        if(conn2.get()!=c.get()&&conn2->socket_fd>=0){
                            auto m2=make_shared<Message>();
                            m2->raw_message=fwd;
                            conn2->add_work(m2);
                            ostringstream L;
                            L<<"d LSUPDATE "<<conn2->neighbor_nodeid<<' '<<newTTL<<' '
                             <<(flood==1?'F':'-')<<' '<<content_length<<" {"
                             <<shortID<<"} "<<originStart<<' '<<fromNode
                             <<" ("<<msg->msg_body<<')';
                            WriteLSUpdate(L.str());
                        }
                    }
                }
                vector<string> ls_neighbors;
                istringstream iss(msg->msg_body);
                string tok;
                while(getline(iss,tok,','))if(!tok.empty())ls_neighbors.push_back(tok);
                bool hadEntry=adjacency_list.count(fromNode)!=0;
                string oldStartTime=hadEntry?adjacency_list[fromNode]->origin_start_time:"";
                {
                    auto& node=adjacency_list[fromNode];
                    if(!node)node=make_shared<Node>();
                    node->nodeid=fromNode;
                    node->origin_start_time=originStart;
                    node->link_state=msg->msg_body;
                    node->neighbors=ls_neighbors;
                }
                bool isDirectNbr=any_of(my_neighbors.begin(),my_neighbors.end(),
                                        [&](const string& n){return n==fromNode;});
                bool gainedNode=!hadEntry;
                bool newerStartTime=originStart>oldStartTime;
                if(!isDirectNbr&&(gainedNode||newerStartTime)){
                    initiate_LSUPDATE_flood(gainedNode?3:4);
                }
            }
        } else if(msg->msg_type=="UCASTAPP"){
            int ttl=stoi(msg->headers["TTL"]);
            string messageID=msg->headers["MessageID"];
            string fromNode=msg->headers["From"];
            string toNode=msg->headers["To"];
            int nxt=stoi(msg->headers["Next-Layer"]);
            int len=msg->content_length;
            string body=msg->msg_body;
            string sid=shortMessageID(messageID);
            if(body.rfind("353UDT/1.0 RDTDATA",0)==0){
                int seq,app; char ch;
                parse_rdtdata(body,seq,app,ch);
                WriteUCASTAPP_RDT(true,'r',c->neighbor_nodeid,ttl,messageID,fromNode,toNode,seq,app,1,ch);
                if(toNode==self_nodeid){
                    FlowKey fk{fromNode,app,self_nodeid};
                    RDT30_State& st=rdt_recv_sessions[fk];
                    if(st.peer_nodeid.empty())st.peer_nodeid=fromNode;
                    st.app_no=app;
                    if(seq==st.seq_no){
                        st.msg_received.push_back(ch);
                        st.seq_no^=1;
                    }
                    string ackBody=make_rdtack_body(seq,app);
                    send_ucastapp_raw(fromNode,max_ttl,ackBody,self_nodeid,'i');
                    if(ch=='\n'){
                        if(app==0){
                            string msgline=st.msg_received.substr(0,st.msg_received.size()-1);
                            cout<<"RDT message '"<<msgline<<"' received from "<<fromNode<<'\n';
                            cout<<self_nodeid<<"> "<<flush;
                        } else if(app==98){
                            static int next_job=1;
                            EchoJob J;
                            J.job_number=next_job++;
                            J.peer_nodeid=fromNode;
                            J.message=st.msg_received;
                            {
                                lock_guard<mutex> lk(echo_srv_m);
                                echo_srv_q.push(J);
                            }
                            echo_srv_cv.notify_one();
                        } else if(app==99){
                            {
                                lock_guard<mutex> lk(echo_cli_m);
                                echo_cli_q.push(st.msg_received);
                            }
                            echo_cli_cv.notify_one();
                        }
                        st.msg_received.clear();
                        st.seq_no=0;
                    }
                } else {
                    int new_ttl=ttl-1;
                    if(new_ttl>0)
                        send_ucastapp_raw(toNode,new_ttl,body,fromNode,'f');
                }
                continue;
            } else if(body.rfind("353UDT/1.0 RDTACK",0)==0){
                int seq,app;
                parse_rdtack(body,seq,app);
                WriteUCASTAPP_RDTACK('r',c->neighbor_nodeid,ttl,messageID,fromNode,toNode,seq,app);
                if(toNode==self_nodeid&&active_sender_state){
                    Event e;
                    e.type=EventType::RDTACK;
                    e.from=fromNode;
                    e.seq=seq;
                    e.app=app;
                    gettimeofday(&e.timestamp,nullptr);
                    push_event(e);
                }
                if(toNode!=self_nodeid){
                    int newttl=ttl-1;
                    if(newttl>0)
                        send_ucastapp_raw(toNode,newttl,body,fromNode,'f');
                }
                continue;
            } else {
                ostringstream lr;
                lr<<"r UCASTAPP "<<c->neighbor_nodeid<<" "<<ttl<<" 0 "<<len<<" {"
                  <<sid<<"} "<<fromNode<<" "<<toNode<<" "<<nxt<<" "<<body;
                WriteUCASTAPP(lr.str());
                if(toNode==self_nodeid&&nxt==1){
                    istringstream iss(body);
                    string proto,udtType,sesid;
                    iss>>proto>>udtType>>sesid;
                    if(udtType=="PING")udt_send(fromNode,max_ttl,sesid,"PONG");
                    else if(udtType=="PONG"){
                        Event e{EventType::PONG,sesid,fromNode,{}};
                        gettimeofday(&e.timestamp,nullptr);
                        push_event(e);
                    } else if(udtType=="TTLZERO"){
                        Event e{EventType::TTLZERO,sesid,fromNode,{}};
                        gettimeofday(&e.timestamp,nullptr);
                        push_event(e);
                    }
                } else if(toNode!=self_nodeid){
                    int new_ttl=ttl-1;
                    if(new_ttl>0){
                        ostringstream lf;
                        lf<<"f UCASTAPP "<<c->neighbor_nodeid<<" "<<new_ttl<<" 0 "<<len<<" {"
                          <<sid<<"} "<<fromNode<<" "<<toNode<<" "<<nxt<<" "<<body;
                        WriteUCASTAPP(lf.str());
                        ostringstream fh;
                        fh<<"353NET/1.0 UCASTAPP\r\nTTL: "<<new_ttl<<"\r\nFlood: 0\r\n"
                          <<"MessageID: "<<messageID<<"\r\nFrom: "<<fromNode<<"\r\n"
                          <<"To: "<<toNode<<"\r\nNext-Layer: "<<nxt<<"\r\n"
                          <<"Content-Length: "<<len<<"\r\n\r\n"<<body;
                        string fraw=fh.str();
                        build_sp_tree();
                        auto hop2=adjacency_list[toNode];
                        while(hop2->pred&&hop2->pred->nodeid!=self_nodeid)hop2=hop2->pred;
                        string nextHop2=hop2->nodeid;
                        for(auto& cc:connection_list){
                            if(cc->neighbor_nodeid==nextHop2){
                                auto m2=make_shared<Message>();
                                m2->raw_message=fraw;
                                cc->add_work(m2);
                                break;
                            }
                        }
                    } else if(nxt==1){
                        istringstream iss(body);
                        string proto,udtType,sesid;
                        iss>>proto>>udtType>>sesid;
                        if(udtType=="PING")udt_send(fromNode,max_ttl,sesid,"TTLZERO");
                    }
                }
            }
        } else break;
    }
    bool wasActiveNeighbor=false;
    {
        lock_guard<mutex> lock(*c->m);
        if(c->socket_fd>=0){
            shutdown(c->socket_fd,SHUT_RDWR);
            c->socket_fd=-1;
        }
        if(!c->neighbor_nodeid.empty()&&!duplicateConn)wasActiveNeighbor=true;
    }
    {
        lock_guard<mutex> lg(m);
        connection_list.erase(remove_if(connection_list.begin(),connection_list.end(),
            [](const shared_ptr<Connection>&p){return p->socket_fd<0;}),connection_list.end());
    }
    c->add_work(nullptr);
    if(c->write_thread_ptr&&c->write_thread_ptr->joinable())
        c->write_thread_ptr->join();
    WriteLogLine("Socket-reading thread terminated");
    if(wasActiveNeighbor)initiate_LSUPDATE_flood(2);
    reaper_add_work(c);
}

void neighbors_thread(){
    while(true){
        vector<string> potential;
        {
            unique_lock<mutex> lock(m);
            if(listen_socket_fd==-1)break;
            potential=my_neighbors;
            for(auto& conn:connection_list)
                if(!conn->neighbor_nodeid.empty()){
                    auto it=find(potential.begin(),potential.end(),conn->neighbor_nodeid);
                    if(it!=potential.end())potential.erase(it);
                }
        }
        for(auto& nbr:potential){
            string host,port;
            size_t p=nbr.find(':');
            if(p!=string::npos){
                host=nbr.substr(0,p);
                port=nbr.substr(p+1);
            }
            if(host.empty())host=LOCALHOST;
            int sock=create_client_socket_and_connect(host.c_str(),port.c_str());
            if(sock>=0){
                auto conn_ptr=make_shared<Connection>();
                conn_ptr->conn_number=next_connection_number++;
                conn_ptr->socket_fd=sock;
                conn_ptr->orig_socket_fd=sock;
                conn_ptr->lsupdateSent=true;
                conn_ptr->m=make_shared<mutex>();
                conn_ptr->cv=make_shared<condition_variable>();
                conn_ptr->read_thread_ptr=make_shared<thread>(read_from_client,conn_ptr);
                conn_ptr->write_thread_ptr=make_shared<thread>(write_to_client,conn_ptr);
                ostringstream oss;
                oss<<"353NET/1.0 SAYHELLO\r\nFrom: "<<self_nodeid<<"\r\nContent-Length: 0\r\n\r\n";
                auto msg=make_shared<Message>();
                msg->raw_message=oss.str();
                conn_ptr->add_work(msg);
                lock_guard<mutex> lock(m);
                connection_list.push_back(conn_ptr);
            }
        }
        sleep(neighbor_retry_interval);
    }
}

void console_thread(){
    while(true){
        cout<<self_nodeid<<"> "<<flush;
        string cmdline;
        if(!getline(cin,cmdline))break;
        stringstream ss(cmdline);
        string command;
        ss>>command;
        if(command.empty())continue;
        if(command=="neighbors"){
            lock_guard<mutex> lock(m);
            bool any=false;
            ostringstream out;
            for(auto& conn:connection_list){
                if(!conn->neighbor_nodeid.empty()){
                    any=true;
                    out<<conn->neighbor_nodeid<<",";
                }
            }
            if(any){
                string s=out.str();
                if(!s.empty()&&s.back()==',')s.pop_back();
                cout<<"Active neighbors of "<<self_nodeid<<":\n\t"<<s<<"\n";
            } else {
                cout<<self_nodeid<<" has no active neighbors\n";
            }
        } else if(command=="netgraph"){
            netgraph_command();
        } else if(command=="forwarding"){
            lock_guard<mutex> lock(m);
            build_sp_tree();
            if(adjacency_list[self_nodeid]->neighbors.empty()||adjacency_list.size()<=1){
                cout<<self_nodeid<<" has an empty forwarding table\n";
            } else {
                for(auto& kv:adjacency_list){
                    if(kv.first==self_nodeid)continue;
                    auto hop=kv.second;
                    while(hop->pred&&hop->pred->nodeid!=self_nodeid)hop=hop->pred;
                    cout<<kv.first<<": "<<hop->nodeid<<"\n";
                }
            }
        } else if(command=="traceroute"){
            string target;
            ss>>target;
            if(target==self_nodeid){
                cout<<"Cannot traceroute to yourself\n";
                continue;
            }
            string sesid,tmp;
            GetObjID(self_nodeid,"ses",sesid,tmp);
            {
                lock_guard<mutex> lg(eventMutex);
                queue<Event> empty;
                swap(eventQueue,empty);
            }
            bool reached=false;
            for(int i=1;i<=max_ttl;++i){
                build_sp_tree();
                timeval start;
                gettimeofday(&start,nullptr);
                Timer timer(msg_lifetime,[&]{
                    Event e;
                    e.type=EventType::TIMEOUT;
                    e.sesid=sesid;
                    push_event(e);
                });
                timer.start();
                udt_send(target,i,sesid,"PING");
                Event e;
                do{
                    e=wait_event();
                } while(e.sesid!=sesid);
                timer.cancel();
                timer.join();
                string rtt=str_timestamp_diff_in_seconds(&start,&e.timestamp);
                if(e.type==EventType::TTLZERO){
                    cout<<i<<" - "<<e.from<<", "<<fixed<<setprecision(3)<<rtt<<"\n";
                } else if(e.type==EventType::PONG){
                    cout<<i<<" - "<<e.from<<", "<<fixed<<setprecision(3)<<rtt<<"\n";
                    cout<<e.from<<" is reached in "<<i<<" steps\n";
                    reached=true;
                    break;
                } else {
                    cout<<i<<" - *\n";
                }
                this_thread::sleep_for(chrono::seconds(3));
            }
            if(!reached){
                cout<<"traceroute: "<<target<<" not reached after "<<max_ttl<<" steps\n";
            }
        } else if(command=="rdtsend"){
            string target,msg;
            ss>>target;
            getline(ss,msg);
            if(!msg.empty()&&msg[0]==' ')msg.erase(0,1);
            rdt_send(target,msg);
        } else if(command=="echoapp"){
            string target;
            ss>>target;
            build_sp_tree();
            if(target==self_nodeid){
                cout<<"Cannot use echoapp command to send message to yourself\n";
                continue;
            }
            if(adjacency_list.find(target)==adjacency_list.end()){
                cout<<target<<" is not reachable\n";
                continue;
            }
            while(true){
                cout<<"echoapp> "<<flush;
                string line;
                getline(cin,line);
                if(line.size()>40){
                    cout<<"line too long (40 characters max); please try again\n";
                    continue;
                }
                line.push_back('\n');
                rdt_send(target,line,98,false);
                string echoed=rdt_receive_a_line(target,99);
                if(echoed=="\n")break;
                cout<<"echoed '"<<echoed.substr(0,echoed.size()-1)<<"' received from "<<target<<'\n';
            }
            cout<<"echoapp: terminated\n";
        } else if(command=="quit"){
            lock_guard<mutex> lock(m);
            for(auto& conn:connection_list){
                if(conn->socket_fd>=0){
                    shutdown(conn->socket_fd,SHUT_RDWR);
                    close(conn->socket_fd);
                    conn->socket_fd=-2;
                }
                if(conn->read_thread_ptr&&conn->read_thread_ptr->joinable())
                    conn->read_thread_ptr->detach();
                if(conn->write_thread_ptr&&conn->write_thread_ptr->joinable())
                    conn->write_thread_ptr->detach();
            }
            if(listen_socket_fd!=-1){
                shutdown(listen_socket_fd,SHUT_RDWR);
                close(listen_socket_fd);
                listen_socket_fd=-1;
            }
            echo_srv_running=false;
            echo_srv_cv.notify_all();
            cout<<"Console thread terminated\n";
            break;
        } else {
            cout<<"Command not recognized. Valid commands:\n"
                "\tneighbors\n"
                "\tnetgraph\n"
                "\tforwarding\n"
                "\ttraceroute <target>\n"
                "\trdtsend <target> <message>\n"
                "\techoapp <target>\n"
                "\tquit\n";
        }
    }
}

int main(int argc,char* argv[]){
    if(argc!=2)exit(-1);
    auto config=parse_config(argv[1]);
    string host=config["startup"]["host"];
    string port=config["startup"]["port"];
    string logfile=config["startup"]["logfile"];
    self_nodeid=(host.empty()?"":host)+":"+port;
    if(config["params"].count("neighbor_retry_interval"))
        neighbor_retry_interval=stoi(config["params"]["neighbor_retry_interval"]);
    if(config["params"].count("max_ttl"))
        max_ttl=stoi(config["params"]["max_ttl"]);
    if(config["params"].count("msg_lifetime"))
        msg_lifetime=stoi(config["params"]["msg_lifetime"]);
    if(config["logging"].count("SAYHELLO"))
        logSAYHELLO=(stoi(config["logging"]["SAYHELLO"])==1);
    if(config["logging"].count("LSUPDATE"))
        logLSUPDATE=(stoi(config["logging"]["LSUPDATE"])==1);
    if(config["logging"].count("UCASTAPP"))
        logUCASTAPP=(stoi(config["logging"]["UCASTAPP"])==1);
    if(!logfile.empty()){
        log_to_file=true;
        myfile.open(logfile,ofstream::out|ofstream::app);
        mylog=&myfile;
    }
    if(config["topology"].count(self_nodeid)){
        string nbrs=config["topology"][self_nodeid];
        istringstream iss(nbrs);
        string tk;
        while(getline(iss,tk,',')){
            tk.erase(remove(tk.begin(),tk.end(),' '),tk.end());
            if(!tk.empty())my_neighbors.push_back(tk);
        }
    }
    {
        lock_guard<mutex> lock(m);
        string dummy;
        GetObjID(self_nodeid,"node",dummy,self_origin_start_time);
    }
    WriteLogLine("Node "+self_nodeid+" starting up");
    listen_socket_fd=create_listening_socket(port.c_str());
    if(listen_socket_fd==-1)exit(-1);
    string server_info=get_ip_and_port_for_server(listen_socket_fd,1);
    WriteLogLine("Listening at "+server_info);
    thread console(console_thread);
    thread reaper(reaper_thread);
    thread neighbors(neighbors_thread);
    thread echo_srv_thread(echo_server_main);
    while(true){
        int newsockfd=my_accept(listen_socket_fd);
        if(newsockfd==-1)break;
        m.lock();
        if(listen_socket_fd==-1){
            m.unlock();
            shutdown(newsockfd,SHUT_RDWR);
            close(newsockfd);
            break;
        }
        auto conn_ptr=make_shared<Connection>();
        conn_ptr->conn_number=next_connection_number++;
        conn_ptr->socket_fd=newsockfd;
        conn_ptr->orig_socket_fd=newsockfd;
        conn_ptr->m=make_shared<mutex>();
        conn_ptr->cv=make_shared<condition_variable>();
        conn_ptr->lsupdateSent=false;
        conn_ptr->read_thread_ptr=make_shared<thread>(read_from_client,conn_ptr);
        conn_ptr->write_thread_ptr=make_shared<thread>(write_to_client,conn_ptr);
        connection_list.push_back(conn_ptr);
        m.unlock();
    }
    console.join();
    echo_srv_thread.detach();
    reaper_add_work(nullptr);
    reaper.join();
    neighbors.detach();
    WriteLogLine("Node "+self_nodeid+" shutting down");
    if(myfile.is_open())myfile.close();
    return 0;
}
