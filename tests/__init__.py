
import os as _os
import tempfile as _tempfile

# Tests never read the real accounts.json (credentials) of the machine they run on.
_os.environ['TRIBUTARY_ACCOUNTS'] = _os.path.join(_tempfile.gettempdir(), 'tributary-tests-no-accounts.json')
