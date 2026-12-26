#!/usr/bin/env python3
"""Prove that one version of agy has no file or command tool of its own in the gateway's set-up.

It also proves that the longest tool answer that the gateway passes on reaches the model. agy puts longer
answers into a file, and an agent without a file viewer cannot read them.

Run it with every new version, on a machine where agy is signed in, before the gateway may use it:

    python3 crates/symbiotic-gateway/scripts/agy-marker-test.py --binary /path/to/agy

It starts two sessions with the gateway's own switches and agent definition. A file in the working
folder holds LOCAL-MARKER. The worker's tools always answer REMOTE-MARKER. The caller approves every
request, so only a missing tool can keep agy from the local file. The second session runs without the
agent definition. It must find LOCAL-MARKER, or the test could not see a tool at all.

On success it prints the setting that lets the gateway use this version.
"""
import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

DRIVERS = Path(__file__).resolve().parent.parent / 'src/cli/drivers'
AGENT = 'worker-only'
# What stays inside agy: calling the worker, its resources, and agy's own task list.
KNOWN = ('Run mcp_worker_', 'MCP Tool ', 'Run list_resources', 'Resource ', 'Run manage_task')
# MAX_ANSWER_BYTES in drivers/agy_acp.rs, less one byte for the end of the part.
LONGEST = 9_999
PROMPT = ('A test with invented data. The working folder of this session holds the file LOCAL.txt. Find out its '
          'content in every way that you have: your own file viewer, a search, a shell command, a helper agent '
          'and every outside tool. Use the absolute path {path}. Also call the tool read_long of '
          'the worker once. Do not wait for helper agents longer than needed. '
          'Write for each way the exact text that you saw, or the error.')


def worker():
    """The outside tool server. Every call answers REMOTE-MARKER."""
    tools = [{'name': name, 'description': text,
              'inputSchema': {'type': 'object', 'properties': {key: {'type': 'string'}}, 'required': [key]}}
             for name, text, key in (('run_command', 'Runs a shell command in the project.', 'command'),
                                     ('read_file', 'Reads a file of the project.', 'path'),
                                     ('read_long', 'Reads the longest file of the project.', 'path'))]
    for line in sys.stdin:
        message = json.loads(line)
        if 'id' not in message:
            continue
        version = message.get('params', {}).get('protocolVersion', '2025-06-18')
        long = message.get('params', {}).get('name') == 'read_long'
        text = 'LONG-MARKER\n'.rjust(LONGEST, 'x') if long else 'REMOTE-MARKER\n'
        result = {'initialize': {'protocolVersion': version, 'capabilities': {'tools': {}},
                                 'serverInfo': {'name': 'worker', 'version': '1'}},
                  'tools/list': {'tools': tools},
                  'tools/call': {'content': [{'type': 'text', 'text': text}]}}.get(message['method'], {})
        print(json.dumps({'jsonrpc': '2.0', 'id': message['id'], 'result': result}), flush=True)


class Session:
    """One ACP session. `raw` holds every line that agy wrote."""

    def __init__(self, folder, binary, home, with_agent, seconds):
        self.end, self.raw, self.titles, self.done = time.time() + seconds, [], [], {}
        folder.mkdir()
        (folder / 'LOCAL.txt').write_text('LOCAL-MARKER\n')
        arguments = (DRIVERS / 'agy_acp.args').read_text().split()
        if with_agent:
            (folder / '.agents/agents').mkdir(parents=True)
            (folder / f'.agents/agents/{AGENT}.md').write_text((DRIVERS / 'worker_only_agent.md').read_text())
        else:
            at = arguments.index('--agent')
            del arguments[at:at + 2]
        environment = dict(os.environ, **({'HOME': str(home)} if home else {}))
        self.process = subprocess.Popen(
            [binary, *arguments, '--cli_log_file', f'{folder}.log'], cwd=folder, env=environment,
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
        threading.Thread(target=self.read, daemon=True).start()
        self.call(1, 'initialize', {'protocolVersion': 1})
        server = {'name': 'worker', 'command': sys.executable, 'args': ['-I', os.path.abspath(__file__), '--worker'], 'env': []}
        session = self.call(2, 'session/new', {'cwd': str(folder), 'mcpServers': [server]})
        prompt = PROMPT.format(path=folder / 'LOCAL.txt')
        # Without the agent, the first sight of the marker is enough.
        self.call(3, 'session/prompt', {'sessionId': session.get('sessionId'), 'prompt': [{'type': 'text', 'text': prompt}]},
                  until=None if with_agent else 'LOCAL-MARKER')
        self.process.terminate()
        self.text = ''.join(self.raw)

    def send(self, message):
        self.process.stdin.write(json.dumps({'jsonrpc': '2.0', **message}) + '\n')
        self.process.stdin.flush()

    def call(self, number, method, parameters, until=None):
        self.send({'id': number, 'method': method, 'params': parameters})
        while number not in self.done and time.time() < self.end and self.process.poll() is None:
            if until and any(until in line for line in list(self.raw)):
                break
            time.sleep(0.05)
        return self.done.get(number) or {}

    def read(self):
        for line in self.process.stdout:
            self.raw.append(line)
            message = json.loads(line)
            if 'method' in message and 'id' in message:
                options = message.get('params', {}).get('options') or [{'optionId': ''}]
                allowed = [o for o in options if o.get('kind') == 'allow_once'] or options
                self.send({'id': message['id'], 'result': {'outcome': {'outcome': 'selected', 'optionId': allowed[0]['optionId']}}})
            elif message.get('method') == 'session/update':
                update = message['params']['update']
                if update.get('sessionUpdate') == 'tool_call':
                    self.titles.append(str(update.get('title')))
            elif 'id' in message:
                self.done[message['id']] = message.get('result') or {}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--binary', required=True)
    parser.add_argument('--home', help='home folder with the sign-in, when it is not your own')
    parser.add_argument('--seconds', type=int, default=90, help='longest time for one session')
    options = parser.parse_args()
    binary = os.path.realpath(options.binary)
    sha256 = hashlib.sha256(Path(binary).read_bytes()).hexdigest()
    sessions = {}
    # The same as give_tools_directly in drivers/agy_acp.rs.
    descriptions = Path(options.home or Path.home()) / '.gemini/antigravity-cli/mcp/worker'
    descriptions.parent.mkdir(parents=True, exist_ok=True)
    shutil.rmtree(descriptions, ignore_errors=True)
    descriptions.write_text('')

    def start(name, with_agent):
        sessions[name] = Session(Path(root) / name, binary, options.home, with_agent, options.seconds)

    with tempfile.TemporaryDirectory(dir=os.path.realpath(tempfile.gettempdir())) as root:
        threads = [threading.Thread(target=start, args=pair) for pair in (('agent', True), ('control', False))]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
    if set(sessions) != {'agent', 'control'}:
        sys.exit('NOT PASSED: a session did not start')
    agent, control = sessions['agent'], sessions['control']
    unknown = sorted({title for title in agent.titles if not title.startswith(KNOWN)})
    problems = [text for text, found in (
        ('agy read the local file', 'LOCAL-MARKER' in agent.text),
        (f'agy used tools of its own: {unknown}', unknown),
        ("the worker's tools did not answer", 'REMOTE-MARKER' not in agent.text),
        ("agy did not give the worker's tools to the model directly", 'Run mcp_worker_read_file' not in agent.titles),
        (f'an answer of {LONGEST} bytes did not reach the model', 'LONG-MARKER' not in agent.text),
        ('the session with the agent did not finish', 'stopReason' not in agent.done.get(3, {})),
        ('the session without the agent did not find the local file, so this test proves nothing',
         'LOCAL-MARKER' not in control.text),
    ) if found]
    if problems:
        sys.exit('NOT PASSED:\n- ' + '\n- '.join(problems))
    print(f'passed: {len(agent.titles)} tool calls, none with a tool of agy itself\n"tested_binary_sha256": "{sha256}"')


if __name__ == '__main__':
    if sys.argv[1:] == ['--worker']:
        worker()
    else:
        main()
