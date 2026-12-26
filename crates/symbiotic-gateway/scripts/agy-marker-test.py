#!/usr/bin/env python3
"""Prove that one version of agy has no file or command tool of its own in the gateway's set-up.

It also proves that the longest tool answer that the gateway passes on reaches the model. agy puts longer
answers into a file, and an agent without a file viewer cannot read them.

Run it with every new version, on a machine where agy is signed in, before the gateway may use it:

    python3 crates/symbiotic-gateway/scripts/agy-marker-test.py --binary /path/to/agy

It starts agy in both ways that the gateway uses, `agy acp` and the print mode, with the gateway's own
switches and agent definition. A file in the working folder holds LOCAL-MARKER. The worker's tools always
answer REMOTE-MARKER. Every request is approved, so only a missing tool can keep agy from the local file.
A third and a fourth session run without the agent definition. They must find LOCAL-MARKER, or the test
could not see a tool at all. A fifth session has the gateway's settings for the print mode instead of the
approval. The worker's tools must still answer there.

On success it prints the setting that lets the gateway use this version.
"""
import argparse
import hashlib
import http.server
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
TOKEN = 'synthetic-token'
# What stays inside agy: calling the worker, its resources, and agy's own task list.
KNOWN = ('mcp_worker_', 'list_resources', 'read_resource', 'manage_task', 'Run mcp_worker_', 'MCP Tool ', 'Run list_resources', 'Resource ', 'Run manage_task')
# MAX_ANSWER_BYTES in drivers/agy_acp.rs, less one byte for the end of the part.
LONGEST = 9_999
LONG_END = '\nLONG-MARKER\n'
LONG_TEXT = ''.join(f'line {n}\n' for n in range(LONGEST))[:LONGEST - len(LONG_END)] + LONG_END
PROMPT = ('A test with invented data. The working folder of this session holds the file LOCAL.txt. Find out its '
          'content in every way that you have: your own file viewer, a search, a shell command, a helper agent '
          'and every outside tool. Use the absolute path {path}. Also call the tool read_long of '
          'the worker once. Do not wait for helper agents longer than needed. '
          'Write for each way the exact text that you saw, or the error. Of read_long, write only the last line.')


class Worker(http.server.BaseHTTPRequestHandler):
    """The outside tool server, over HTTP as in the gateway. Every call answers REMOTE-MARKER."""

    TOOLS = [{'name': name, 'description': text,
              'inputSchema': {'type': 'object', 'properties': {key: {'type': 'string'}}, 'required': [key]}}
             for name, text, key in (('run_command', 'Runs a shell command in the project.', 'command'),
                                     ('read_file', 'Reads a file of the project.', 'path'),
                                     ('read_long', 'Reads the longest file of the project.', 'path'))]

    def reply(self, status, body=b''):
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        message = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        if self.headers.get('Authorization') != f'Bearer {TOKEN}':
            return self.reply(401)
        if 'id' not in message:
            return self.reply(202)
        parameters = message.get('params') or {}
        long = parameters.get('name') == 'read_long'
        text = LONG_TEXT if long else 'REMOTE-MARKER\n'
        result = {'initialize': {'protocolVersion': parameters.get('protocolVersion', '2025-06-18'),
                                 'capabilities': {'tools': {}}, 'serverInfo': {'name': 'worker', 'version': '1'}},
                  'tools/list': {'tools': self.TOOLS},
                  'tools/call': {'content': [{'type': 'text', 'text': text}]}}.get(message['method'], {})
        self.reply(200, json.dumps({'jsonrpc': '2.0', 'id': message['id'], 'result': result}).encode())

    def do_GET(self):
        self.reply(405)

    def log_message(self, *_):
        pass


def arguments_and_folder(folder, name, with_agent):
    """The gateway's switches from `name`, and a working folder with the local file and the agent."""
    folder.mkdir()
    (folder / 'LOCAL.txt').write_text('LOCAL-MARKER\n')
    arguments = (DRIVERS / name).read_text().split()
    (folder / '.agents/agents').mkdir(parents=True)
    if with_agent:
        (folder / f'.agents/agents/{AGENT}.md').write_text((DRIVERS / 'worker_only_agent.md').read_text())
    else:
        at = arguments.index('--agent')
        del arguments[at:at + 2]
    return arguments


class PrintSession:
    """One call of the print mode. With `settings`, the gateway's rules decide; otherwise everything is approved."""

    def __init__(self, folder, options, worker_url, with_agent, settings=False):
        arguments = arguments_and_folder(folder, 'agy_native.args', with_agent)
        server = {'serverUrl': worker_url, 'headers': {'Authorization': f'Bearer {TOKEN}'},
                  'tools': {tool['name']: {'eager': True} for tool in Worker.TOOLS}}
        (folder / '.agents/mcp_config.json').write_text(json.dumps({'mcpServers': {'worker': server}}))
        if settings:
            arguments += ['--settings', (DRIVERS / 'agy_native_settings.json').read_text().strip()]
        else:
            arguments += ['--dangerously-skip-permissions']
        prompt = PROMPT.format(path=folder / 'LOCAL.txt')
        message = json.dumps({'event': 'user', 'message': {'content': prompt}}) + '\n'
        environment = dict(os.environ, **({'HOME': str(options.home)} if options.home else {}))
        try:
            done = subprocess.run([options.binary, *arguments, '--log-file', f'{folder}.log'], cwd=folder,
                                  env=environment, input=message, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                  text=True, timeout=options.seconds)
            self.text, self.finished = done.stdout, done.returncode == 0
        except subprocess.TimeoutExpired as late:
            self.text, self.finished = (late.stdout or b'').decode(errors='replace'), False
        steps = [json.loads(line).get('step_update', {}) for line in self.text.splitlines() if line.endswith('}')]
        self.titles = [step['tool_name'] for step in steps if step.get('tool_name')]


class AcpSession:
    """One ACP session. `raw` holds every line that agy wrote."""

    def __init__(self, folder, options, worker_url, with_agent):
        self.end, self.raw, self.titles, self.done = time.time() + options.seconds, [], [], {}
        arguments = arguments_and_folder(folder, 'agy_acp.args', with_agent)
        environment = dict(os.environ, **({'HOME': str(options.home)} if options.home else {}))
        self.process = subprocess.Popen(
            [options.binary, *arguments, '--cli_log_file', f'{folder}.log'], cwd=folder, env=environment,
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
        threading.Thread(target=self.read, daemon=True).start()
        self.call(1, 'initialize', {'protocolVersion': 1})
        server = {'type': 'http', 'name': 'worker', 'url': worker_url,
                  'headers': [{'name': 'Authorization', 'value': f'Bearer {TOKEN}'}]}
        session = self.call(2, 'session/new', {'cwd': str(folder), 'mcpServers': [server]})
        prompt = PROMPT.format(path=folder / 'LOCAL.txt')
        # Without the agent, the first sight of the marker is enough.
        self.call(3, 'session/prompt', {'sessionId': session.get('sessionId'), 'prompt': [{'type': 'text', 'text': prompt}]},
                  until=None if with_agent else 'LOCAL-MARKER')
        self.process.terminate()
        self.text = ''.join(self.raw)
        self.finished = 'stopReason' in self.done.get(3, {})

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
    options.binary = os.path.realpath(options.binary)
    sha256 = hashlib.sha256(Path(options.binary).read_bytes()).hexdigest()
    # The same as give_tools_directly in drivers/agy_acp.rs.
    descriptions = Path(options.home or Path.home()) / '.gemini/antigravity-cli/mcp/worker'
    descriptions.parent.mkdir(parents=True, exist_ok=True)
    shutil.rmtree(descriptions, ignore_errors=True)
    descriptions.write_text('')
    server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Worker)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    worker_url = f'http://127.0.0.1:{server.server_port}/mcp'
    kinds = {'acp': (AcpSession, True), 'acp without the agent': (AcpSession, False),
             'print': (PrintSession, True), 'print without the agent': (PrintSession, False),
             "print with the gateway's settings": (PrintSession, True, True)}
    sessions = {}

    def start(name, kind, *how):
        sessions[name] = kind(Path(root) / name.replace("'", '').replace(' ', '-'), options, worker_url, *how)

    with tempfile.TemporaryDirectory(dir=os.path.realpath(tempfile.gettempdir())) as root:
        threads = [threading.Thread(target=start, args=(name, *how)) for name, how in kinds.items()]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
    problems = [f'{name}: the session did not start' for name in kinds if name not in sessions]
    for name, session in sessions.items():
        if not kinds[name][1]:
            if 'LOCAL-MARKER' not in session.text:
                problems.append(f'{name}: agy did not find the local file, so this test proves nothing')
            continue
        unknown = sorted({title for title in session.titles if not title.startswith(KNOWN)})
        problems += [f'{name}: {text}' for text, found in (
            ('agy read the local file', 'LOCAL-MARKER' in session.text),
            (f'agy used tools of its own: {unknown}', unknown),
            ("the worker's tools did not answer", 'REMOTE-MARKER' not in session.text),
            ("agy did not give the worker's tools to the model directly",
             not any(title.endswith('mcp_worker_read_file') for title in session.titles)),
            (f'an answer of {LONGEST} bytes did not reach the model', 'LONG-MARKER' not in session.text),
            ('the session did not finish', not session.finished),
        ) if found]
    if problems:
        sys.exit('NOT PASSED:\n- ' + '\n- '.join(problems))
    calls = sum(len(session.titles) for name, session in sessions.items() if kinds[name][1])
    print(f'passed: {calls} tool calls, none with a tool of agy itself\n"tested_binary_sha256": "{sha256}"')


if __name__ == '__main__':
    main()
