import queues
import state_machine

class HandoverDone:
    """Put on the queue once the state machine reports its shutdown complete:
    every order final, or out of cancel attempts (StateMachine.shutdown_complete).
    The queue is first-in first-out, so when the network thread takes this
    off, it has already taken every action decided before. It isn't an
    action: whoever drains the queue must recognise it and stop there.

    all_final tells the network thread whether any order may still be open,
    which decides whether the dead man's switch may be cleared.
    """

    def __init__(self, all_final):
        self.all_final = all_final


def follow_log(path, follow=True, q=None, source=None):
    """Feed every event in a session log to a StateMachine.

    follow=True (live): wait for each new event as the network thread
    appends it, and return after session_end. `source` is the network
    thread's EventQueue, whose appends wake this reader at once.
    follow=False (replay): the file is finished, so end of file also ends the
    session. This covers sessions that crashed before writing session_end.
    Live and replay share this one loop, so a replay exercises the same code.

    Decisions go on `q` (a queues.ActionQueue, or anything with put()) for
    the network thread to carry out; without q (replay) they're printed.
    """
    sm = state_machine.StateMachine()
    handover_sent = False
    for event in queues.read_events(path, follow=follow, source=source):
        for decision in sm.update(event):
            if q is not None:
                # .get: logs from before 12-06 have no mono_ns.
                q.put((event["ts"], event.get("mono_ns"), decision))  # live: the network thread carries it out
            else:
                print(event["ts"], decision)  # replay: no network thread
        if q is not None and not handover_sent and sm.shutdown_complete():
            q.put(HandoverDone(all_final=sm.all_orders_final()))
            handover_sent = True
        if event["event"] == "session_end":
            return
