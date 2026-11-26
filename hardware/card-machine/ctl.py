import socket,json,sys
def call(method, params=None, timeout=120):
    s=socket.create_connection(("127.0.0.1",47300),timeout=timeout)
    s.sendall((json.dumps({"id":1,"method":method,"params":params or {}})+"\n").encode())
    data=b""
    while not data.endswith(b"\n"):
        c=s.recv(1<<20)
        if not c: break
        data+=c
    s.close()
    return json.loads(data)
if __name__=="__main__":
    m=sys.argv[1]; p=json.loads(sys.argv[2]) if len(sys.argv)>2 else {}
    if p and isinstance(p,str) and p.startswith("@"): p=json.load(open(p[1:]))
    print(json.dumps(call(m,p),indent=1)[:int(sys.argv[3]) if len(sys.argv)>3 else 6000])
