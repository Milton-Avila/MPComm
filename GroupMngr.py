from socket import *
import pickle
from constMP import *

port = GROUPMNGR_TCP_PORT
membership = []

def serverLoop():
  serverSock = socket(AF_INET, SOCK_STREAM)
  serverSock.setsockopt(SOL_SOCKET, SO_REUSEADDR, 1)
  serverSock.bind(('0.0.0.0', port))
  serverSock.listen(6)
  while(1):
    (conn, addr) = serverSock.accept()
    msgPack = conn.recv(2048)
    req = pickle.loads(msgPack)
    if req["op"] == "register":
      membership.append((req["ipaddr"], req["tcp_port"], req["udp_port"]))
      print('Registered peer: ', req)
    elif req["op"] == "list":
      print('List of peers sent: ', membership)
      conn.send(pickle.dumps(membership))
    elif req["op"] == "unregister":
      pass
    elif req["op"] == "stop":
      print("Stopping.")
      serverSock.close()
      break
    else:
      pass

  conn.close()

serverLoop()
