"""Installed CLI and OpenCode-plugin entry scenarios, using the explicit test bundle."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import unittest


class InstalledScenarios(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory(prefix='mcts-e2e-', dir=os.environ['TMPDIR'])
        self.addCleanup(self.directory.cleanup)
        self.home = Path(self.directory.name)
        self.env = os.environ.copy()
        self.env.update(HOME=str(self.home), XDG_CONFIG_HOME=str(self.home / '.config'))
        for key in ['PYTHONPATH', 'PYTHONHOME', 'VIRTUAL_ENV']:
            self.env.pop(key, None)
        bundle = Path(os.environ['MCTS_E2E_BUNDLE']).resolve()
        subprocess.run(['python3', str(bundle / 'install.py')], env=self.env, check=True)
        self.prefix = self.home / '.local/share/mcts'
        self.env['PATH'] = str(self.prefix / 'bin') + ':' + os.environ['PATH']
        subprocess.run(['mcts', '--help'], env=self.env, check=True, stdout=subprocess.DEVNULL)
        subprocess.run(['mcts', 'install', '--target', 'opencode'], env=self.env, check=True)
        # Verify the installed packages and their resources outside the checkout.
        subprocess.run([str(self.prefix / 'python/bin/python3'), '-c',
                        "from importlib.metadata import version; from importlib.resources import files; "
                        "assert version('xgovernor-mcts') == version('xgovernor-tasks') == '0.1.0'; "
                        "assert files('xgovernor_mcts').joinpath('bridge/plugin_manifest.json').is_file()"],
                       env=self.env, cwd=self.home, check=True)

    def call(self, *arguments):
        return json.loads(subprocess.check_output(['mcts', *arguments], env=self.env, cwd=self.home))

    def check_artifacts(self, run_id):
        directory = self.prefix / 'runs' / run_id
        self.assertIn('+one', (directory / 'selected.patch').read_text())
        self.assertTrue((directory / 'workspace.tar').is_file())
        self.assertEqual(json.loads((directory / 'state.json').read_text())['cleanup'], 'complete')

    def test_command_line_entry(self):
        request = self.prefix / 'examples/memory-request.json'
        run_id = self.call('run', '--request', str(request))['run_id']
        for _ in range(100):
            result = self.call('result', run_id)
            if result['run']['status'] in ['completed', 'failed', 'interrupted']:
                break
            time.sleep(.1)
        self.assertEqual(result['run']['status'], 'completed', result)
        self.assertEqual(result['result']['answer'], 'one')
        self.check_artifacts(run_id)
        print('CLI_SCENARIO', json.dumps(result), flush=True)

    def test_opencode_plugin_entry(self):
        # Load the installed V2 plugin and exercise the MCP command it registers.
        # The real OpenCode process and E2B/solver are substituted in this skeleton.
        node = os.environ.get('MCTS_E2E_NODE', 'node')
        output = subprocess.check_output([node, '--input-type=module', '-e', r'''
import {readFileSync} from 'node:fs';
import {spawn} from 'node:child_process';
const root=process.env.HOME+'/.config/opencode';
const plugin=await import('data:text/javascript;base64,'+Buffer.from(readFileSync(root+'/plugins/mcts.js')).toString('base64'));
if(!readFileSync(root+'/skills/mcts/SKILL.md','utf8').includes('mcts_start'))throw Error('Missing skill');
let registration;
await plugin.default.setup({mcp:{transform:async edit=>edit({get:()=>undefined,set:(name,value)=>{if(name!=='mcts')throw Error(name);registration=value;}})}});
if(JSON.stringify(registration.command)!==JSON.stringify(['mcts','mcp']))throw Error('Wrong MCP command');
const server=spawn(registration.command[0],registration.command.slice(1),{stdio:['pipe','pipe','inherit']});
const pending=new Map();let sequence=0,buffer='';
server.stdout.on('data',chunk=>{buffer+=chunk;let end;while((end=buffer.indexOf('\n'))>=0){const value=JSON.parse(buffer.slice(0,end));buffer=buffer.slice(end+1);const pair=pending.get(value.id);if(pair){pending.delete(value.id);value.error?pair.reject(Error(JSON.stringify(value.error))):pair.resolve(value.result);}}});
server.on('exit',code=>{for(const pair of pending.values())pair.reject(Error('MCP exited '+code));});
function rpc(method,params){return new Promise((resolve,reject)=>{const id=++sequence;pending.set(id,{resolve,reject});server.stdin.write(JSON.stringify({jsonrpc:'2.0',id,method,params})+'\n');});}
async function call(name,arguments_){const result=await rpc('tools/call',{name,arguments:arguments_});if(result.isError)throw Error(JSON.stringify(result));return JSON.parse(result.content.find(c=>c.type==='text').text);}
try{
 await rpc('initialize',{protocolVersion:'2024-11-05',capabilities:{},clientInfo:{name:'plugin-entry-scenario',version:'1'}});
 const tools=(await rpc('tools/list',{})).tools;if(!tools.some(t=>t.name==='mcts_start'))throw Error('Missing tools');
 const request=JSON.parse(readFileSync(process.env.HOME+'/.local/share/mcts/examples/memory-request.json','utf8'));
 const start=await call('mcts_start',request);
 let result;
 for(let i=0;i<100;i++){result=await call('mcts_result',{run_id:start.run_id});if(['completed','failed','interrupted'].includes(result.run.status))break;await new Promise(r=>setTimeout(r,100));}
 if(result.run.status!=='completed'||result.run.cleanup!=='complete'||result.result.answer!=='one')throw Error(JSON.stringify(result));
 console.log(JSON.stringify(result));
}finally{server.stdin.end();server.kill();}
'''], env=self.env, cwd=self.home, timeout=30)
        result = json.loads(output)
        self.check_artifacts(result['run']['run_id'])
        print('PLUGIN_SCENARIO', json.dumps(result), flush=True)


if __name__ == '__main__':
    unittest.main(verbosity=2)
