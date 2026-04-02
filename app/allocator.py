import logging
from typing import List
from prefect import task, get_run_logger
from app.constants import CONFIG

from threading import Lock, Semaphore

import asyncio
from typing import List


class ResourceAllocator:

    def __init__(self):
        self.mvn_path_list: List[str] = CONFIG.maven_project
        self.lock = Lock()
        self.semaphore = Semaphore(len(self.mvn_path_list))
        self.map = {}

    def allocate_project_path(self, flow_id: str):
        get_run_logger().info(f"{flow_id} waiting for resource allocation... {self.semaphore}")
        self.semaphore.acquire()
        with self.lock:
            path = self.mvn_path_list.pop(0)
            self.map[flow_id] = path
            get_run_logger().info(f"resource allocated : {path}, {len(self.mvn_path_list)} left")
            return path

    def release_project_path(self, flow_id: str):
        with self.lock:
            if flow_id not in self.map:
                logging.warning(f"flow_id {flow_id} not in map")
                return
            path = self.map.pop(flow_id)
            self.mvn_path_list.append(path)
        self.semaphore.release()
        logging.info(f"resource released : {path}, {len(self.mvn_path_list)} left")


class AsyncResourceAllocator:

    def __init__(self):
        self.mvn_path_list: List[str] = CONFIG.maven_project
        self.lock = asyncio.Lock()
        self.semaphore = asyncio.Semaphore(len(self.mvn_path_list))
        self.map = {}

    async def allocate_project_path(self, flow_id: str):
        get_run_logger().info(f"{flow_id} waiting for resource allocation... {self.semaphore}")
        await self.semaphore.acquire()
        async with self.lock:
            path = self.mvn_path_list.pop(0)
            self.map[flow_id] = path
            get_run_logger().info(f"resource allocated : {path}, {len(self.mvn_path_list)} left")
            return path

    async def release_project_path(self, flow_id: str):
        async with self.lock:
            if flow_id not in self.map:
                logging.warning(f"flow_id {flow_id} not in map")
                return
            path = self.map.pop(flow_id)
            self.mvn_path_list.append(path)
        self.semaphore.release()
        logging.info(f"resource released : {path}, {len(self.mvn_path_list)} left")


import shutil
import os

def delete_project_folder(project_path):
    if os.path.exists(project_path):
        # shutil.rmtree(project_path)
        clean_project_directory(project_path)
        print(f"Deleted project folder: {project_path}")
    else:
        print(f"Project folder does not exist: {project_path}")

def delete_someone(item_path):
    if os.path.isdir(item_path):
        shutil.rmtree(item_path)  # 删除文件夹及其内容
        print(f"Deleted folder: {item_path}")
    else:
        os.remove(item_path)  # 删除文件
        print(f"Deleted file: {item_path}")

def clean_project_directory(project_path):
    if os.path.exists(project_path):
        # 遍历项目路径下的所有文件和文件夹
        for item in os.listdir(project_path):
            item_path = os.path.join(project_path, item)
            # 检查是否是要保留的文件夹
            if item_path == os.path.join(project_path, "target"):
                for item1 in os.listdir(item_path):
                    item_path1 = os.path.join(item_path, item1)
                    if item_path1 == os.path.join(project_path, "target", "site"):
                        for item2 in os.listdir(item_path1):
                            item_path2 = os.path.join(item_path1, item2)
                            if item_path2 != os.path.join(project_path, "target", "site", "clover"):
                                delete_someone(item_path2)
                    else:
                        delete_someone(item_path1)
            else:
                delete_someone(item_path)
    else:
        print(f"Project folder does not exist: {project_path}")

class Allocator_Agent:
    def __init__(self):
        self.semaphore = asyncio.Semaphore(1)
        self.lock = asyncio.Lock()
        self.map = {}

    async def allocate_project_path(self, flow_id: str, fixed_path: str):
        get_run_logger().info(f"{flow_id} waiting for resource allocation... {self.semaphore}")
        await self.semaphore.acquire()
        async with self.lock:
            self.map[flow_id] = fixed_path
            get_run_logger().info(f"resource allocated : {fixed_path}")
            return fixed_path

    async def release_project_path(self, flow_id: str):
        async with self.lock:
            if flow_id not in self.map:
                logging.warning(f"flow_id {flow_id} not in map")
                return
            path = self.map.pop(flow_id)
        self.semaphore.release()
        delete_project_folder(path)
        logging.info(f"resource released : {path}")

ALLOCATOR = AsyncResourceAllocator()
ALLOCATOR_AGENT = Allocator_Agent()
