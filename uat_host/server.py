"""Standalone UAT hosting bootstrap. No learning routes or production dependencies."""
import json
import os
import sys
from http.server import BaseHTTPRequestHandler, HTTPServer

EXPECTED_MODE = 'isolated-host-only'
FORBIDDEN_ENV_FRAGMENTS = ('DATABASE', 'POSTGRES', 'PGHOST', 'PGUSER', 'PGPASSWORD', 'DB_URL', 'DB_HOST', 'JWT_SECRET', 'API_KEY', 'SUPABASE', 'SERVICE_ROLE_KEY', 'REDIS', 'GUMROAD', 'STRIPE', 'SMTP')


def verify_environment(environ):
    if environ.get('KIARO_UAT_HOST_MODE') != EXPECTED_MODE:
        raise RuntimeError('Isolated hosting mode is not explicitly enabled')
    if any(fragment in key.upper() for key in environ for fragment in FORBIDDEN_ENV_FRAGMENTS):
        raise RuntimeError('Forbidden dependency configuration present')


def deny_outbound_network(event, args):
    if event in ('socket.connect', 'socket.getaddrinfo', 'socket.gethostbyname', 'socket.gethostbyaddr', 'socket.sendto'):
        raise PermissionError('Outbound network access disabled in bootstrap')


class Handler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.0'
    server_version = 'KiaroUATBootstrap/1'
    sys_version = ''

    def log_message(self, format, *args):
        # Never log incoming paths, headers, credentials, or payloads.
        pass

    def reply(self, code, payload, head=False):
        data = json.dumps(payload, separators=(',', ':')).encode('utf-8')
        self.send_response(code)
        self.send_header('Content-Type', 'application/json; charset=utf-8')
        self.send_header('Cache-Control', 'no-store')
        self.send_header('X-Content-Type-Options', 'nosniff')
        self.send_header('X-Robots-Tag', 'noindex, nofollow')
        self.send_header('Content-Length', str(len(data)))
        self.send_header('Connection', 'close')
        self.end_headers()
        if not head:
            self.wfile.write(data)

    def do_GET(self):
        self.dispatch(False)

    def do_HEAD(self):
        self.dispatch(True)

    def dispatch(self, head):
        if self.path in ('/', '/healthz'):
            self.reply(200, {'status':'healthy','mode':EXPECTED_MODE,'uat_release':'NO_GO','learning_api':'disabled','database':'not_configured','ai_provider':'disabled','authentication':'not_configured'}, head)
        elif self.path == '/readyz':
            self.reply(503, {'status':'not_ready','uat_release':'NO_GO'}, head)
        else:
            self.reply(404, {'error':'not_found'}, head)

    def denied(self):
        self.reply(405, {'error':'method_not_allowed'})

    do_POST = do_PUT = do_PATCH = do_DELETE = do_OPTIONS = do_TRACE = do_CONNECT = denied


class BoundedHTTPServer(HTTPServer):
    def get_request(self):
        sock, addr = super().get_request()
        sock.settimeout(3)
        return sock, addr


def main():
    verify_environment(os.environ)
    port = int(os.environ.get('PORT', '10000'))
    if not 1 <= port <= 65535:
        raise RuntimeError('Invalid port')
    sys.addaudithook(deny_outbound_network)
    with BoundedHTTPServer(('0.0.0.0', port), Handler) as server:
        print('Isolated hosting bootstrap listening; UAT readiness NO_GO', flush=True)
        server.serve_forever()


if __name__ == '__main__':
    main()
