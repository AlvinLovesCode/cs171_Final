import asyncio
import json
import random
import sys
from typing import Any, Dict, Tuple

from config import (
    host,
    min_delay,
    max_delay,
    node_ids,
    ports,
    can_propose,
    get_votes,
    promise_quorum,
    vote_quorum,
    accept_quorum,
    vote_timeout,
)


class StudentNode:
    def __init__(self, node_id: int):
        self.node_id = node_id
        self.port = ports[node_id]
        self.paused = False

        # Core replicated state
        self.playlist: set[int] = set()
        self.changelog: Dict[int, Tuple[str, int]] = {}  # {log_index: (op, song)}

        # Paxos per-index state:
        self.promised: Dict[int, int] = {}  # {log_index: highest_promised_ballot}
        self.accepted: Dict[int, Tuple[int, Tuple[str, int]]] = {}  # {log_index: (accept_num, (op, song))}
        self.highest_ballot_seen: Dict[int, int] = {} # {log_index: max_ballot_seen}

        self.active_proposals: Dict[int, Dict[str, Any]] = {}

        self.playlist_file = f"playlist_{node_id}.txt"
        self.changes_file = f"changes_{node_id}.log"
        self.messages_file = f"messages_{node_id}.log"
        self._init_files()

    def _init_files(self):
        open(self.playlist_file, "w").close()
        open(self.changes_file, "w").close()
        open(self.messages_file, "w").close()

    def log_message(self, direction: str, peer: Any, msg: dict):
        if direction not in ("SEND", "RECV"):
            return

        arrow = "-->" if direction == "SEND" else "<--"
        msg_type = msg.get("type", "")
        display_type = "VOTE REQUEST" if msg_type == "VOTE_REQUEST" else msg_type

        ballot = msg.get("ballot_num")
        log_idx = msg.get("log_index")
        fields = [f"ballot_num={ballot}", f"log_index={log_idx}"]

        if msg_type == "PROMISE":
            accept_num = msg.get("accept_num", None)
            accept_op = msg.get("accept_op", None)
            if isinstance(accept_op, (list, tuple)) and len(accept_op) == 2:
                accept_op = f"{accept_op[0].lower()} {accept_op[1]}"
            fields.append(f"accept_num={accept_num}")
            fields.append(f"accept_op={accept_op}")

        elif msg_type in ("VOTE_REQUEST", "VOTE_REPLY", "ACCEPT", "ACCEPTED", "DECIDE"):
            op = msg.get("op")
            song = msg.get("song")
            op_str = f"{op.lower()} {song}" if op and song is not None else "None"
            if msg_type == "VOTE_REPLY":
                fields.append(f"O={op_str:<15} vote={msg.get('vote')}")
            else:
                fields.append(f"O={op_str}")

        if msg_type == "SYNC_REQUEST":
            line = f"{self.node_id} {arrow} {peer}: {display_type:<14} from_index={msg.get('from_index')}\n"
            with open(self.messages_file, "a") as f:
                f.write(line)
            return
        elif msg_type == "SYNC_RESPONSE":
            line = f"{self.node_id} {arrow} {peer}: {display_type:<14} entries={len(msg.get('entries', []))}\n"
            with open(self.messages_file, "a") as f:
                f.write(line)
            return

        line = f"{self.node_id} {arrow} {peer}: {display_type:<14} " + "   ".join(fields) + "\n"
        with open(self.messages_file, "a") as f:
            f.write(line)
        
        

    def sync_files(self):
        """Rewrite playlist_k.txt and changes_k.log from current committed changelog."""
        self.playlist.clear()
        with open(self.changes_file, "w") as f:
            for idx in range(self.next_log_index()):
                op, song = self.changelog[idx]
                f.write(f"{idx} {op} {song}\n")
                if op == "ADD":
                    self.playlist.add(song)
                elif op == "DELETE":
                    self.playlist.discard(song)

        with open(self.playlist_file, "w") as f:
            for song in sorted(self.playlist):
                f.write(f"{song}\n")

    def next_log_index(self) -> int:
        """Return the smallest available log index not yet decided."""
        idx = 0
        while idx in self.changelog:
            idx += 1
        return idx

    def next_ballot(self, log_index: int) -> int:
        """Return a unique integer ballot strictly higher than any seen for log_index."""
        max_seen = max(
            self.highest_ballot_seen.get(log_index, 0),
            self.promised.get(log_index, 0),
        )
        ballot = self.node_id
        while ballot <= max_seen:
            ballot += len(node_ids)
        self.highest_ballot_seen[log_index] = ballot
        return ballot

    async def send_peer_message(self, target_id: int, msg: dict):
        """Send a message to a peer with a random delay. Dropped if paused."""
        if self.paused:
            return

        msg["sender"] = self.node_id
        self.log_message("SEND", target_id, msg)

        if target_id == self.node_id:
            await self.handle_peer_message(msg)
            return

        async def _delayed_send():
            await asyncio.sleep(random.uniform(min_delay, max_delay))
            if self.paused:
                return
            try:
                reader, writer = await asyncio.open_connection(host, ports[target_id])
                writer.write((json.dumps(msg) + "\n").encode())
                await writer.drain()
                writer.close()
                await writer.wait_closed()
            except (ConnectionRefusedError, OSError):
                pass

        asyncio.create_task(_delayed_send())

    async def broadcast(self, msg: dict):
        for nid in node_ids:
            await self.send_peer_message(nid, dict(msg))

    async def handle_connection(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        try:
            data = await reader.readline()
            if not data:
                return
            msg = json.loads(data.decode().strip())
        except Exception:
            return
        finally:
            writer.close()
            await writer.wait_closed()

        msg_type = msg.get("type")

        # Control commands from CLI bypass pause state
        if msg_type in ("CLI_PROPOSE", "CLI_PAUSE", "CLI_RESUME"):
            await self.handle_cli_command(msg)
            return

        # Peer-to-peer messages are dropped while paused
        if self.paused:
            return

        self.log_message("RECV", msg.get("sender"), msg)
        await self.handle_peer_message(msg)

    # ---------------- CLI Handlers ----------------

    async def handle_cli_command(self, msg: dict):
        cmd = msg["type"]
        if cmd == "CLI_PAUSE":
            self.paused = True
        elif cmd == "CLI_RESUME":
            self.paused = False
            await self.broadcast({
                "type": "SYNC_REQUEST",
                "from_index": self.next_log_index(),
            })
        elif cmd == "CLI_PROPOSE":
            if self.paused:
                return
            song = int(msg["song"])
            op = msg["op"]
            if not can_propose(self.node_id, song, op, self.playlist):
                return
            await self.start_proposal(op, song)


    async def start_proposal(self, op: str, song: int):
        """Phase 1a: Pick smallest undecided log_index and higher ballot_num, broadcast PREPARE."""
        log_index = self.next_log_index()
        # broadcast PREPARE
        ballot_num = self.next_ballot(log_index)
        self.active_proposals[log_index] = {
            "ballot_num": ballot_num,
            "op": op,
            "song": song,
            "phase": "PREPARE",
            "promises": {},     # {sender_id: (accept_num, accept_op)}
            "yes_votes": set(),
            "no_votes": set(),
            "accepts": set(),
            "vote_timer": None,
        }
        await self.broadcast({
            "type": "PREPARE",
            "ballot_num": ballot_num,
            "log_index": log_index,
        })
    async def handle_prepare(self, msg: dict):
        """Phase 1b: Promise if ballot_num > current promised ballot for log_index."""
        ballot_num = msg["ballot_num"]
        log_index = msg["log_index"]
        sender = msg["sender"]

        if ballot_num > self.highest_ballot_seen.get(log_index, 0):
            self.highest_ballot_seen[log_index] = ballot_num

        if log_index in self.changelog:
            op, song = self.changelog[log_index]
            await self.send_peer_message(sender, {
                "type": "DECIDE",
                "ballot_num": self.promised.get(log_index, ballot_num),
                "log_index": log_index,
                "op": op,
                "song": song,
            })
            return

        current_promised = self.promised.get(log_index, -1)
        if ballot_num > current_promised:
            self.promised[log_index] = ballot_num

            if log_index in self.accepted:
                accept_num, accept_op = self.accepted[log_index]
            else:
                accept_num, accept_op = None, None

            await self.send_peer_message(sender, {
                "type": "PROMISE",
                "ballot_num": ballot_num,
                "log_index": log_index,
                "accept_num": accept_num,
                "accept_op": accept_op,
            })
    async def handle_promise(self, msg: dict):
        """Phase 2a: Collect PROMISEs; adopt highest accepted op or start voting."""
        log_index = msg["log_index"]
        ballot_num = msg["ballot_num"]
        sender = msg["sender"]

        prop = self.active_proposals.get(log_index)
        if not prop or prop["ballot_num"] != ballot_num or prop["phase"] != "PREPARE":
            return

        prop["promises"][sender] = (msg.get("accept_num"), msg.get("accept_op"))

        if len(prop["promises"]) >= promise_quorum:
            # Check if any peer already accepted an operation for this log_index
            accepted_entries = [
                (a_num, a_op)
                for a_num, a_op in prop["promises"].values()
                if a_num is not None and a_op is not None
            ]

            if accepted_entries:
                # Adopt the operation with the highest accept_num and skip straight to ACCEPT
                _, best_op = max(accepted_entries, key=lambda x: x[0])
                prop["op"], prop["song"] = best_op[0], best_op[1]
                prop["phase"] = "ACCEPT"

                await self.broadcast({
                    "type": "ACCEPT",
                    "ballot_num": ballot_num,
                    "log_index": log_index,
                    "op": prop["op"],
                    "song": prop["song"],
                })
            else:
                # No prior accepted op: gather votes before proceeding
                prop["phase"] = "VOTE"
                prop["vote_timer"] = asyncio.create_task(
                    self._vote_timeout(log_index, ballot_num)
                )

                await self.broadcast({
                    "type": "VOTE_REQUEST",
                    "ballot_num": ballot_num,
                    "log_index": log_index,
                    "op": prop["op"],
                    "song": prop["song"],
                })

    async def _vote_timeout(self, log_index: int, ballot_num: int):
        """Abort proposal if enough YES votes are not gathered within vote_timeout seconds."""
        try:
            await asyncio.sleep(vote_timeout)
            prop = self.active_proposals.get(log_index)
            if prop and prop["ballot_num"] == ballot_num and prop["phase"] == "VOTE":
                prop["phase"] = "FAILED"
                self.active_proposals.pop(log_index, None)
        except asyncio.CancelledError:
            pass

    async def handle_vote_request(self, msg: dict):
        """Evaluate song preference and reply with YES or NO."""
        vote = get_votes(self.node_id, msg["song"], msg["op"])

        await self.send_peer_message(msg["sender"], {
            "type": "VOTE_REPLY",
            "ballot_num": msg["ballot_num"],
            "log_index": msg["log_index"],
            "op": msg["op"],
            "song": msg["song"],
            "vote": vote,
        })

    async def handle_vote_reply(self, msg: dict):
        """Tally votes: 3 YES -> broadcast ACCEPT; 3 NO -> abort proposal."""
        log_index = msg["log_index"]
        ballot_num = msg["ballot_num"]
        sender = msg["sender"]
        vote = msg["vote"]

        prop = self.active_proposals.get(log_index)
        if not prop or prop["ballot_num"] != ballot_num or prop["phase"] != "VOTE":
            return

        if vote == "YES":
            prop["yes_votes"].add(sender)
        else:
            prop["no_votes"].add(sender)

        if len(prop["yes_votes"]) >= vote_quorum:
            if prop["vote_timer"]:
                prop["vote_timer"].cancel()
            prop["phase"] = "ACCEPT"

            await self.broadcast({
                "type": "ACCEPT",
                "ballot_num": ballot_num,
                "log_index": log_index,
                "op": prop["op"],
                "song": prop["song"],
            })

        elif len(prop["no_votes"]) >= vote_quorum:
            if prop["vote_timer"]:
                prop["vote_timer"].cancel()
            prop["phase"] = "FAILED"
            self.active_proposals.pop(log_index, None)

    async def handle_accept(self, msg: dict):
        """Phase 2b: Accept if ballot_num >= current promised ballot for log_index."""
        ballot_num = msg["ballot_num"]
        log_index = msg["log_index"]
        op = msg["op"]
        song = msg["song"]
        sender = msg["sender"]

        self.highest_ballot_seen[log_index] = max(
            ballot_num,
            self.highest_ballot_seen.get(log_index, 0),
        )

        # Do not overwrite an already committed log entry
        if log_index in self.changelog:
            return

        current_promised = self.promised.get(log_index, -1)
        if ballot_num >= current_promised:
            self.promised[log_index] = ballot_num
            self.accepted[log_index] = (ballot_num, (op, song))

            await self.send_peer_message(sender, {
                "type": "ACCEPTED",
                "ballot_num": ballot_num,
                "log_index": log_index,
                "op": op,
                "song": song,
            })

    async def handle_accepted(self, msg: dict):
        """Collect ACCEPTED messages and broadcast DECIDE once quorum is reached."""
        ballot_num = msg["ballot_num"]
        log_index = msg["log_index"]
        sender = msg["sender"]
        op = msg["op"]
        song = msg["song"]

        # Update highest ballot seen
        self.highest_ballot_seen[log_index] = max(
            ballot_num,
            self.highest_ballot_seen.get(log_index, 0)
        )

        # Ignore if this index is already decided
        if log_index in self.changelog:
            return

        # Find the active proposal for this log index
        proposal = self.active_proposals.get(log_index)

        if proposal is None:
            return

        # Ignore responses for a different ballot
        if proposal["ballot_num"] != ballot_num:
            return

        # Only process ACCEPTED during the ACCEPT phase
        if proposal["phase"] != "ACCEPT":
            return

        # Make sure the accepted operation matches our proposal
        if proposal["op"] != op or proposal["song"] != song:
            return

        # Only count valid participants
        if sender not in node_ids:
            return

        # Record the acceptance
        proposal["accepts"].add(sender)

        # Check whether the accept quorum has been reached
        if len(proposal["accepts"]) >= accept_quorum:
            proposal["phase"] = "DECIDE"

            await self.broadcast({
                "type": "DECIDE",
                "ballot_num": ballot_num,
                "log_index": log_index,
                "op": op,
                "song": song,
            })

    async def handle_decide(self, msg: dict):
        """Commit the decided operation and update the replicated state."""
        ballot_num = msg["ballot_num"]
        log_index = msg["log_index"]
        op = msg["op"]
        song = msg["song"]

        # Update highest ballot seen
        self.highest_ballot_seen[log_index] = max(
            ballot_num,
            self.highest_ballot_seen.get(log_index, 0)
        )

        # Never overwrite an already decided operation
        if log_index in self.changelog:
            return

        # Check whether earlier log entries are missing
        missing_entries = log_index > self.next_log_index()

        # Commit the operation to the changelog
        self.changelog[log_index] = (op, song)

        # Remove any active proposal for this index
        proposal = self.active_proposals.pop(log_index, None)

        # Cancel the voting timer if it is still running
        if proposal is not None:
            timer = proposal.get("vote_timer")

            if timer is not None and not timer.done():
                timer.cancel()

        # Update playlist and changelog files
        self.sync_files()

        # Request missing entries if this decision arrived out of order
        if missing_entries:
            await self.broadcast({
                "type": "SYNC_REQUEST",
                "from_index": self.next_log_index(),
            })
    async def handle_sync_request(self, msg: dict):
        """Send all committed changelog entries starting from from_index to the requester."""
        sender = msg["sender"]
        if sender == self.node_id:
            return

        from_index = msg.get("from_index", 0)
        entries = [
            [idx, op, song]
            for idx, (op, song) in sorted(self.changelog.items())
            if idx >= from_index
        ]

        if entries:
            await self.send_peer_message(sender, {
                "type": "SYNC_RESPONSE",
                "entries": entries,
            })

    async def handle_sync_response(self, msg: dict):
        """Merge missing committed entries into changelog and update files."""
        entries = msg.get("entries", [])
        updated = False

        for idx, op, song in entries:
            if idx not in self.changelog:
                self.changelog[idx] = (op, song)
                updated = True

                # Clean up any active proposal for this now-decided index
                proposal = self.active_proposals.pop(idx, None)
                if proposal is not None:
                    timer = proposal.get("vote_timer")
                    if timer is not None and not timer.done():
                        timer.cancel()

        if updated:
            self.sync_files()
    
    async def handle_peer_message(self, msg: dict):
        msg_type = msg.get("type")
        if msg_type == "PREPARE":
            await self.handle_prepare(msg)
        elif msg_type == "PROMISE":
            await self.handle_promise(msg)
        elif msg_type == "VOTE_REQUEST":
            await self.handle_vote_request(msg)
        elif msg_type == "VOTE_REPLY":
            await self.handle_vote_reply(msg)
        elif msg_type == "ACCEPT":
            await self.handle_accept(msg)
        elif msg_type == "ACCEPTED":
            await self.handle_accepted(msg)
        elif msg_type == "DECIDE":
            await self.handle_decide(msg)
        elif msg_type == "SYNC_REQUEST":
            await self.handle_sync_request(msg)
        elif msg_type == "SYNC_RESPONSE":
            await self.handle_sync_response(msg)

    async def run(self):
        server = await asyncio.start_server(self.handle_connection, host, self.port)
        async with server:
            await server.serve_forever()
    

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: python3 node.py <node_id>")
        sys.exit(1)
    node = StudentNode(int(sys.argv[1]))
    asyncio.run(node.run())