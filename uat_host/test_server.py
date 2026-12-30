"""Local acceptance: socket server subprocess only, never production network."""
import http.client
import json
import os
import socket
import subprocess
import sys
import time
import unittest
from server import verify_environment, deny_outbound_network


class IsolationTests(unittest.TestCase):
    def test_explicit_mode(self):
        with self.assertRaises(RuntimeError): verify_environment({})
        with self.assertRaises(RuntimeError): verify_environment({'KIARO_UAT_HOST_MODE':'production'})
        verify_environment({'KIARO_UAT_HOST_MODE':'isolated-host-only'})

    def test_credentials_fail_closed(self):
        for name in ('DATABASE_URL','POSTGRES_URL','PGHOST','JWT_SECRET','OPENAI_API_KEY','ANTHROPIC_API_KEY','AI_GATEWAY_API_KEY','GEMINI_API_KEY','SUPABASE_SERVICE_ROLE_KEY','REDIS_URL','ai_gateway_api_key','STRIPE_KEY','SMTP_PASSWORD'):
            with self.subTest(name=name), self.assertRaises(RuntimeError):
                verify_environment({'KIARO_UAT_HOST_MODE':'isolated-host-only',name:'test-placeholder'})

    def test_outbound_denial(self):
        for event in ('socket.connect','socket.getaddrinfo','socket.gethostbyname','socket.gethostbyaddr','socket.sendto'):
            with self.subTest(event=event), self.assertRaises(PermissionError): deny_outbound_network(event, ())

    def test_http_gate(self):
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', 0)); port = sock.getsockname()[1]
        process = subprocess.Popen([sys.executable,'-B','server.py'], env={'KIARO_UAT_HOST_MODE':'isolated-host-only','PORT':str(port)}, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        try:
            def request(method,path):
                client=http.client.HTTPConnection('127.0.0.1', port, timeout=1)
                try:
                    client.request(method,path); response=client.getresponse(); return response.status,response.read(),dict(response.getheaders())
                finally: client.close()
            for _ in range(50):
                try: result=request('GET','/healthz'); break
                except (OSError,http.client.HTTPException): time.sleep(.1)
            else: self.fail('server never started')
            code,body,headers=result
            self.assertEqual(code,200); self.assertEqual(json.loads(body)['uat_release'],'NO_GO'); self.assertEqual(headers['Cache-Control'],'no-store')
            for method,path,expected in [('GET','/readyz',503),('HEAD','/healthz',200),('GET','/login',404),('GET','/practice/spelling',404),('GET','/api/teacher',404),('POST','/login',405),('POST','/healthz',405),('OPTIONS','/healthz',405)]:
                with self.subTest(method=method,path=path): self.assertEqual(request(method,path)[0],expected)
        finally:
            process.terminate(); process.communicate(timeout=5)

if __name__ == '__main__': unittest.main()
