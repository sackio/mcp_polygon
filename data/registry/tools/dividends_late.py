"""dividends_all: read the last 120 days of ex-dates again (late listings, corrected amounts).

The writer, _dividends in src/mcp_massive/refdata_refresh.py, runs inside the shared MCP container and reads 30 days
until that container restarts. This job calls the committed function ten minutes after each of its runs. After that
restart, drop it from the news-first-times line of k8s/jobs.tsv, with this file.
  dividends_late.py [first ex-date]   REFDATA_DIR = folder of the file, default data/refdata"""
import importlib.util, os, sys, types
import requests

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))


def writer():
    """refdata_refresh.py by path, without the MCP package and without httpx, which the job image lacks."""
    os.environ.setdefault('REFDATA_DIR', os.path.join(ROOT, 'data/refdata'))
    sys.modules.setdefault('httpx', types.SimpleNamespace(Client=object))
    s = importlib.util.spec_from_file_location('refdata_refresh', os.path.join(ROOT, 'src/mcp_massive/refdata_refresh.py'))
    m = importlib.util.module_from_spec(s); s.loader.exec_module(m)
    return m


class Http(requests.Session):
    def get(self, url, **k):
        return super().get(url, timeout=60, **k)


if __name__ == '__main__':
    key = [l.split('=', 1)[1].strip().strip('"\'') for l in open(os.path.join(ROOT, '.env')) if l.split('=', 1)[0] in ('MASSIVE_API_KEY', 'POLYGON_API_KEY')][0]
    c = Http(); c.headers['Authorization'] = f'Bearer {key}'
    print('dividends_late:', writer()._dividends(c, *sys.argv[1:2]))
