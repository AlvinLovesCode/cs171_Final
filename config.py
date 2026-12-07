import os

host = "127.0.0.1"
node_ids = [1,2,3,4,5]
ports = {k: 5000 + k for k in node_ids}

min_delay = 2.0
max_delay = 3.0
vote_timeout = 20.0

promise_quorum = 2 # > 1/3 of participants
vote_quorum = 3 # majority of participants
accept_quorum = 4 # > 2/3 of participants

def get_songpref(node_id:int, song:int) -> str:
    song_str = f"{song:05d}"
    digit = int(song_str[node_id - 1]) # k-th digit
    if digit in (1,2):
        return "L"
    elif digit in (3,4):
        return "D"
    else:
        return "I"

def can_propose(node_id:int, song:int, op: str, playlist:set[int]) -> bool:
    if op == "ADD" and song in playlist:
        return False
    if op == "DELETE" and song not in playlist:
        return False
    
    pref = get_songpref(node_id, song)
    if pref == "L" and op == "ADD":
        return True
    if pref == "D" and op == "DELETE":
        return True
    return False

def get_votes(node_id:int, song:int, op: str) -> str:
    pref = get_songpref(node_id, song)
    if pref == "I":
        return "YES"
    if pref == "L":
        if op == "ADD":
            return "YES"
        if op == "DELETE":
            return "NO"
    if pref == "D":
        if op == "DELETE":
            return "YES"
        if op == "ADD":
            return "NO"
    return "NO"
