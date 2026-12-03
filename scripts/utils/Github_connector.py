# Databricks notebook source
# MAGIC %run ./func_utils

# COMMAND ----------

# MAGIC %run ./constants

# COMMAND ----------

# DBTITLE 1,GITHUB Helper
from github import Github
from github.GithubException import UnknownObjectException, GithubException
import time
from datetime import datetime
from github import InputGitTreeElement
from github import Github
from github.Auth import AppAuth
import base64
import tempfile
import requests

class GithubConnector:
    def __init__(self, env, repo_name, owner_name, branch_name, scope='github_sf', key='github_pat'):
        self.env = env
        self.constants = const_config[self.env] 
        APP_ID = dbutils.secrets.get(scope=self.constants.scope_name, key="APP_ID")
        INSTALLATION_ID = int(dbutils.secrets.get(scope=self.constants.scope_name, key="INSTALLATION_ID"))
        auth = AppAuth(APP_ID, base64.b64decode(dbutils.secrets.get(scope=self.constants.scope_name, key=self.constants.key_name)).decode('utf-8'))
        self.__repo = Github(auth=auth.get_installation_auth(INSTALLATION_ID)).get_repo(f"{owner_name}/{repo_name}")
        self.branch_name = branch_name
        self.log = get_log('INFO', 'Github Connector')


    def _read_files_using_tree_api(self, folder_path):
        """Use Git Trees API for directories with 1000+ files (bypasses Contents API limit)."""
        try:
            branch = self.__repo.get_branch(self.branch_name)
            tree = self.__repo.get_git_tree(branch.commit.sha, recursive=True)
          
            if getattr(tree, 'truncated', False) or tree.raw_data.get('truncated', False):
                self.log.warning("Git tree response was truncated. Some files may be missing.")
          
            # Normalize folder_path (remove trailing slash)
            folder_prefix = folder_path.rstrip('/') + '/'
            files_list = {}
          
            for element in tree.tree:
                if element.type == "blob" and element.path.startswith(folder_prefix):
                    file_name = element.path.split("/")[-1]
                    blob = self.__repo.get_git_blob(element.sha)
                    decoded_content = base64.b64decode(blob.content).decode('utf-8')
                    tmpdir = tempfile.mkdtemp()
                    temp_file_path = f"{tmpdir}/{file_name}"
                    with open(temp_file_path, "w", encoding="utf-8") as f:
                        f.write(decoded_content)
                    files_list[file_name] = temp_file_path
          
            self.log.info(f"Tree API: Retrieved {len(files_list)} files from {folder_path}")
            return files_list
        except Exception as e:
          self.log.error(f"Error reading files using Tree API: {e}")
          return None
            
    def read_files_from_github(self,folder_path, use_tree_api=False):
        if use_tree_api:
          return self._read_files_using_tree_api(folder_path)
        try:
            files = self.__repo.get_contents(folder_path, ref=self.branch_name)
            self.log.info(f"{files}")
            # If Contents API returns 1000 items, it's likely truncated — switch to Trees API
            self.log.info(f"Contents API returned type={type(files).__name__}, len={len(files)}")
            if len(files) >= 1000:
                self.log.info(f"Contents API returned {len(files)} items (limit reached). Switching to Trees API.")
                return self._read_files_using_tree_api(folder_path)
            files_list = {}
            for file in files:
                if file.type == "file":
                    if file.encoding == "none":
                        response = requests.get(file.download_url)
                        response.raise_for_status()
                        decoded_content = response.text
                    else:
                        decoded_content = file.decoded_content.decode('utf-8')
                    tmpdir = tempfile.mkdtemp()
                    temp_file_path = f"{tmpdir}/{file.name}"
                    with open(temp_file_path, "w", encoding="utf-8") as f:
                        f.write(decoded_content)
                    files_list[file.name]=temp_file_path
                elif file.type == 'dir':
                    files_list.update(self.read_files_from_github(file.path))
            return files_list
        except UnknownObjectException as e:
            self.log.error(f"Folder not found at path: {folder_path} and got error {e}")
            return None


    def write_multiple_files_to_github(self, file_path, data, commit_message):
        tree_elements = []
        for file_name, content in data.items():
                element = InputGitTreeElement(path=file_path+file_name, mode='100644', type='blob', content=content)
                tree_elements.append(element)
        base = self.__repo.get_branch(self.branch_name)
        tree = self.__repo.create_git_tree(tree_elements, base.commit.commit.tree)
        parent = self.__repo.get_git_commit(base.commit.sha)
        commit = self.__repo.create_git_commit(commit_message, tree, [parent])
        self.__repo.get_git_ref(f"heads/{self.branch_name}").edit(commit.sha)

    def _branch_exists(self, branch_name):
        """Check if an exact branch exists using get_branch (exact match, no prefix matching)."""
        try:
            self.__repo.get_branch(branch_name)
            return True
        except GithubException as e:
            if e.status == 404:
                return False
            raise

    def _ensure_branch(self, branch_name, sha):
        """Ensure branch exists pointing to the given SHA. Handles stale refs (422 errors)."""
        if self._branch_exists(branch_name):
            self.log.info(f"Branch-{branch_name} already exists")
            return

        # Branch doesn't exist, try to create it
        self.log.info(f"Branch {branch_name} does not exist, creating...")
        try:
            self.__repo.create_git_ref(ref=f"refs/heads/{branch_name}", sha=sha)
            self.log.info(f"Branch {branch_name} created successfully")
        except GithubException as e:
            if e.status == 422:
                # 422 means stale/ghost ref still exists after deletion
                # Delete the stale ref and recreate, or update it
                self.log.info(f"Stale ref detected for {branch_name}, deleting and recreating...")
                try:
                    stale_ref = self.__repo.get_git_ref(f"heads/{branch_name}")
                    stale_ref.delete()
                    time.sleep(2)    # Wait for GitHub to fully process the deletion
                    self.__repo.create_git_ref(ref=f"refs/heads/{branch_name}", sha=sha)
                    self.log.info(f"Branch {branch_name} recreated successfully after stale ref cleanup")
                except GithubException as inner_e:
                    # If delete+recreate also fails, try updating the ref directly
                    self.log.info(f"Got error in updating:{inner_e}")
                    self.log.info(f"Fallback: updating existing ref for {branch_name}")
                    ref = self.__repo.get_git_ref(f"heads/{branch_name}")
                    ref.edit(sha, force=True)
                    self.log.info(f"Branch {branch_name} ref updated successfully")
            else:
                raise

    def check_pr_exist(self, head_branch_name, base_branch_name):
        pr_list = self.__repo.get_pulls(state='open', head=f"{self.__repo.owner.login}:{head_branch_name}", base=base_branch_name)
        pr_count = pr_list.totalCount
        if pr_count==1 and pr_list[0].head.ref==head_branch_name and pr_list[0].base.ref==base_branch_name:
            self.log.info(f"PR Link already exists:{pr_list[0].html_url}")
            return None, None
        elif pr_count>1:
            error = f"There are multiple PR links availble for {head_branch_name}"
            self.log.info(f"{error}")
            return None, error
        else:
            return pr_count, None
        
    def create_pr_branch(self,env):
        try:
            main_branch = self.__repo.get_branch("main")
            new_branch_name = self.branch_name.replace('feature','release')#+'_1112'

            # Ensure the target branch exists (handles stale refs / 422 errors)
            self._ensure_branch(new_branch_name, main_branch.commit.sha)
            pr_count, error = self.check_pr_exist(self.branch_name, new_branch_name)
            # Create a pull request from current branch to the new branch
            if pr_count == 0:
                self.log.info(f"Creating PR link for branch {self.branch_name}")
                pr = self.__repo.create_pull(
                        title=f"Merge {self.branch_name} into {new_branch_name}",
                        body=f"Automated PR from {self.branch_name} into {new_branch_name}",
                        head=self.branch_name,
                        base=new_branch_name
                )
                
                self.log.info(f"PR Link: {pr.html_url}")
                if env == "prod":
                    pr_count_main, error = self.check_pr_exist(new_branch_name, "main")
                    if pr_count_main == 0:
                        main_pr = self.__repo.create_pull(
                                title=f"Merge {new_branch_name} into main",
                                body=f"Automated PR from {new_branch_name} into main",
                                head=new_branch_name,
                                base="main"
                        )
                        self.log.info(f"PR Link for release to main branch: {main_pr.html_url}")
                return None
        except Exception as e:
            error = f"Error in creating PR:{e}"
            self.log.info(f"{error}")
            return error
    
    def write_single_file_to_github(self, file_path, file_name, file_content, commit_message):
        try:
            full_path = f"{file_path}/{file_name}"
            self.__repo.get_git_ref(f"heads/{self.branch_name}")
            start_time = datetime.now()
            file_sha = None
            try:
                file = self.__repo.get_contents(full_path, ref=self.branch_name)
                result = self.__repo.update_file(full_path, commit_message, file_content, file.sha, branch=self.branch_name)
                file_sha = result['content'].sha
            except Exception as e:
                self.log.info(f"Creating file for the first time:{e}")
                result = self.__repo.create_file(full_path, commit_message, file_content, branch=self.branch_name)
                file_sha = result['content'].sha
            flag = False
            while True:
                self.log.info(f"Waiting for file to be created... {file_sha}")
                try:
                    self.__repo.get_git_ref(f"heads/{self.branch_name}") 
                    file_sha_from_git = self.__repo.get_contents(full_path, ref=self.branch_name)
                    if file_sha_from_git.sha == file_sha:
                        self.log.info("File created")
                        flag = True
                        break
                    elif (datetime.now()-start_time).total_seconds() > 10:
                        break
                except Exception as e:
                    time.sleep(3)
                    if (datetime.now()-start_time).total_seconds() > 10:
                        break
            return flag
        except Exception as e:
            self.log.error(f"Error in write_single_file_to_github for {file_name}: {e}")
            return False

    def read_single_file_from_github(self,file_path, file_name):
        full_path = f"{file_path}/{file_name}"
        self.__repo.get_git_ref(f"heads/{self.branch_name}") 
        time.sleep(2)
        try:
            file = self.__repo.get_contents(full_path, ref=self.branch_name)
            decoded_content = file.decoded_content.decode('utf-8')
            return decoded_content
        except Exception as e:
            self.log.info(f"File not found...:{e}")