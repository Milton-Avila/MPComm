from socket import *
import pickle
from constMP import *
import time
import sys

serverSock = socket(AF_INET, SOCK_STREAM)
serverSock.setsockopt(SOL_SOCKET, SO_REUSEADDR, 1)
serverSock.bind(('0.0.0.0', SERVER_PORT))
serverSock.listen(6)

def mainLoop():
  cont = 1
  while 1:
    nMsgs = promptUser()
    clientSock = socket(AF_INET, SOCK_STREAM)
    clientSock.connect((GROUPMNGR_ADDR, GROUPMNGR_TCP_PORT))
    req = {"op": "list"}
    msg = pickle.dumps(req)
    clientSock.send(msg)
    msg = clientSock.recv(2048)
    clientSock.close()
    peerList = pickle.loads(msg)
    print("List of Peers: ", peerList)
    startPeers(peerList, nMsgs)
    if nMsgs != 0:
      print('Now, wait for the message logs from the communicating peers...')
      waitForLogsAndCompare(nMsgs)
    else:
      print('Stopping.')
      serverSock.close()
      
      cSock = socket(AF_INET, SOCK_STREAM)
      cSock.connect((GROUPMNGR_ADDR, GROUPMNGR_TCP_PORT))
      req = {"op": "stop"}
      msg = pickle.dumps(req)
      cSock.send(msg)
      cSock.close()
      break

def promptUser():
  nMsgs = int(input('Enter the number of messages for each peer to send (0 to terminate)=> '))
  return nMsgs

def startPeers(peerList, nMsgs):
  peerNumber = 0
  for peer in peerList:
    clientSock = socket(AF_INET, SOCK_STREAM)
    clientSock.connect((peer[0], peer[1]))
    msg = (peerNumber, nMsgs)
    msgPack = pickle.dumps(msg)
    clientSock.send(msgPack)
    msgPack = clientSock.recv(512)
    print(pickle.loads(msgPack))
    clientSock.close()
    peerNumber = peerNumber + 1

def waitForLogsAndCompare(N_MSGS):
  numPeers = 0
  msgs = []

  while numPeers < N:
    (conn, addr) = serverSock.accept()
    msgPack = conn.recv(32768)
    print('Received log from peer')
    conn.close()
    msgs.append(pickle.loads(msgPack))
    numPeers = numPeers + 1

  unordered = 0

  for j in range(0, N_MSGS * N):
    firstMsg = msgs[0][j]
    for i in range(1, N):
      if firstMsg != msgs[i][j]:
        unordered = unordered + 1
        break
  
  print('Found ' + str(unordered) + ' unordered message rounds')

mainLoop()
