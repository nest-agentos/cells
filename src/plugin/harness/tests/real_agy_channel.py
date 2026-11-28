#!/usr/bin/env python3
"""Exercise real agy and Cells using a local Gemini fixture and no account credentials."""
import http.server
import json
import os
import pathlib
import shlex
import shutil
import socket
import subprocess
import tempfile
import threading
import time
import urllib.request
import uuid

TOKEN = 'agy-channel-fixture-owner-0123456789'
STEPS = [
    ('session_context', {'section': 'task'}, 'frozen-fixture-scope'),
    ('session_report', {'id': 'progress', 'message': {'type': 'progress', 'content': 'Fixture progress'}}, 'accepted'),
    ('session_request', {'id': 'read', 'method': 'fixture.read', 'params': {}}, 'mustYield'),
    ('session_response', {'id': 'read'}, 'verified-host-reply'),
    ('session_receipt', {'id': 'progress'}, 'accepted'),
]


class Model(http.server.BaseHTTPRequestHandler):
    expected = 0
    sent = False
    failure = None
    calls = 0

    def do_POST(self):
        Model.calls += 1
        query = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        if self.path.split('?')[0].endswith(':countTokens'):
            self.reply('application/json', b'{"totalTokens":1}')
            return
        try:
            self.respond(query)
        except (AssertionError, IndexError, KeyError, TypeError) as error:
            Model.failure = str(error) or type(error).__name__
            self.send_error(400, 'fixture model assertion failed')

    def respond(self, query):
        if Model.sent:
            result = next(part['functionResponse'] for part in reversed(query['contents'])
                          for part in reversed(part['parts']) if 'functionResponse' in part)
            name, _, marker = STEPS[Model.expected]
            assert result['name'] == f'mcp_cells_session_{name}'
            assert marker in result['response'].get('output', ''), f'{name} did not return {marker}'
            Model.expected += 1
        if Model.expected in (3, 5) and Model.sent:
            part = {'text': 'fixture-turn-settled'}
            Model.sent = False
        else:
            name, args, _ = STEPS[Model.expected]
            tool = f'mcp_cells_session_{name}'
            advertised = {entry['name'] for group in query['tools'] for entry in group.get('functionDeclarations', [])}
            assert tool in advertised, f'{tool} missing from the model tool list'
            part = {'functionCall': {'name': tool, 'args': {**args, 'toolSummary': 'Probe scoped channel'}}}
            Model.sent = True
        data = json.dumps({'candidates': [{'content': {'role': 'model', 'parts': [part]}, 'finishReason': 'STOP'}],
                           'usageMetadata': {'promptTokenCount': 10, 'candidatesTokenCount': 1, 'totalTokenCount': 11}})
        self.reply('text/event-stream', f'data: {data}\n\n'.encode())

    def reply(self, content_type, data):
        self.send_response(200)
        self.send_header('Content-Type', content_type)
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *_):
        pass


def call(port, name, args):
    namespace, operation = name.split('_', 1)
    domain = 'projects' if namespace == 'project' else namespace
    url = f'http://127.0.0.1:{port}/v1/api/{domain}/{operation}'
    headers = {'Authorization': 'Bearer ' + TOKEN, 'Content-Type': 'application/json'}
    request = urllib.request.Request(url, json.dumps(args).encode(), headers)
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            result = json.load(response)
    except urllib.error.HTTPError as error:
        raise AssertionError((name, error.code, json.load(error).get('error'))) from None
    assert result['ok'], result.get('error')
    return result['value']


def wait_until(check):
    deadline = time.monotonic() + 20
    while True:
        try:
            result = check()
        except OSError:
            result = None
        if result:
            return result
        assert time.monotonic() < deadline, Model.failure or 'fixture timed out'
        time.sleep(.05)


def write_fixture(root, port, model_port):
    for name in ['export/work', 'home/.gemini/antigravity-cli']:
        (root / name).mkdir(parents=True)
    settings = {'modelProvider': 'gemini', 'model': 'Fixture', 'customModelsConfig': {'customModels': {'fixture': {
        'modelName': 'gemini-api://generativelanguage.googleapis.com/models/fixture', 'label': 'Fixture',
        'toolFormatterType': 'TOOL_FORMATTER_TYPE_NONE'}}}}
    (root / 'home/.gemini/antigravity-cli/settings.json').write_text(json.dumps(settings))
    command = root / 'agy-fixture'
    agy = shutil.which(os.environ.get('AGY_BINARY', 'agy'))
    assert agy, 'agy 1.5 is required'
    command.write_text(f'#!/bin/sh\nexport GOOGLE_GEMINI_BASE_URL=http://127.0.0.1:{model_port}\nexec {shlex.quote(agy)} --model Fixture "$@"\n')
    command.chmod(0o700)
    config = root / 'cells.toml'
    config.write_text(f'''listen="127.0.0.1:{port}"
server_id="agy-channel-fixture"
execution=true
token="{TOKEN}"
[projects]
root={json.dumps(str(root / "catalog"))}
isolation="none"
network=true
[plugin_options.mcp]
listen="127.0.0.1:0"
[[exports]]
alias="files"
path={json.dumps(str(root / "export"))}
access="rw"
[[harnesses]]
id="agy"
kind="agy"
command={json.dumps(str(command))}
home={json.dumps(str(root / "home"))}
projects=true
''')
    return config


def verify(port, root):
    epoch = wait_until(lambda: call(port, 'harness_profiles', {})['epoch'])
    project = call(port, 'project_register', {'name': 'Fixture', 'alias': 'files', 'path': '', 'access': 'rw'})['project']
    binding = {'projectId': project['id'], 'revision': project['revision']}
    scope = {**binding, 'scopeId': 'fixture'}
    call(port, 'project_channel_open', {**scope, 'cwd': 'work', 'snapshot': {'task': {'id': 'frozen-fixture-scope'}}})
    args = {**binding, 'profileId': 'agy', 'epoch': epoch}

    def mutate(name, **extra):
        receipt = call(port, name, {**args, 'requestId': str(uuid.uuid4()), **extra})
        assert receipt['outcome'] == 'committed', (receipt.get('error'), Model.failure)
        return receipt['result']

    session = mutate('harness_create', workspaceId=project['id'], directory='work')['session']['id']

    def turn(expected):
        receipt = mutate('harness_turn', sessionId=session, prompt='Exercise the local channel fixture', model='Fixture')
        def finished():
            current = call(port, 'harness_session_info', {**args, 'sessionId': session})['session']
            return current if current.get('lastTurnId') == receipt['turnId'] else None
        current = wait_until(finished)
        assert current['lastTurnResult'] == 'completed', (current.get('lastTurnResult'), Model.failure)
        assert Model.expected == expected, Model.failure
        assert not list((root / 'home').glob('channel-*')), 'turn-private configuration leaked'

    turn(3)
    request = call(port, 'project_channel_requests', scope)['requests'][0]
    assert request['request']['id'] == 'read' and request['response'] is None
    call(port, 'project_channel_respond', {**scope, 'id': 'read', 'requestDigest': request['requestDigest'],
                                         'status': 'ok', 'payload': {'id': 'verified-host-reply'}, 'error': None})
    turn(5)
    print('agy: verified scoped context, report, request, response and receipt over two native turns')


if __name__ == '__main__':
    binary = pathlib.Path(os.environ.get('CELLS_BINARY', 'tools/cells/target/debug/cells')).resolve()
    with tempfile.TemporaryDirectory(prefix='real-agy-channel-') as directory, \
            http.server.ThreadingHTTPServer(('127.0.0.1', 0), Model) as model:
        root = pathlib.Path(directory)
        threading.Thread(target=model.serve_forever, daemon=True).start()
        with socket.socket() as free:
            free.bind(('127.0.0.1', 0))
            port = free.getsockname()[1]
        config = write_fixture(root, port, model.server_port)
        env = {**os.environ, 'GEMINI_API_KEY': 'local-fixture-only'}
        log = root / 'cells.log'
        with log.open('w') as output:
            process = subprocess.Popen([str(binary), str(config)], env=env, stdout=output, stderr=output)
        try:
            verify(port, root)
        except Exception:
            print('fixture model calls', Model.calls, 'completed tool calls', Model.expected)
            for line in log.read_text().splitlines():
                if not line.startswith("{"):
                    continue
                row = json.loads(line)
                if row.get('event') in ('channel.native.configure', 'channel.operation', 'harness.agy.turn'):
                    fields = row['fields']
                    print(row['event'], {key: fields.get(key) for key in ('operation', 'configured', 'code', 'result')})
            native_logs = list((root / 'home/.gemini/antigravity-cli/log').glob('*.log'))
            if native_logs:
                print(native_logs[-1].read_text()[-1800:])
            raise
        finally:
            process.terminate()
            try:
                process.wait(timeout=6)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=3)
            model.shutdown()
