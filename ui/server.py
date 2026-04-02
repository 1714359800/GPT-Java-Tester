"""
a simple fastapi server to serve the ui
"""
import asyncio
import os
import pickle
import sys
import json
import time
import uuid
import zipfile
from datetime import datetime
from typing import List, TypeVar

import httpx
from fastapi.middleware.cors import CORSMiddleware
from prefect import get_run_logger
from pydantic import BaseModel
from collections import Counter
import difflib
from io import BytesIO

from starlette.requests import Request

from app.constants import CoverageMode, PROJECT_ROOT
from app.flows.main import unit_test_dataset, unit_test_static, unit_test_dynamics
from app.utils.Parse_clover_xml import parse_clover_xml

sys.path.append(os.path.dirname(os.path.dirname(__file__)))
from fastapi import FastAPI, HTTPException, Form
from fastapi.responses import FileResponse
from app.database import Database, BatchAttemptStatus, get_db_key
from app.classes import AttemptStatus, IterationStatus, TestStatus, FlowRunRequest, Dataset, CloverTestRequest
from app.constants import CONFIG
from app.utils import *

# 创建一个 FastAPI 应用程序实例
app = FastAPI()
db = Database()
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # 允许访问的源
    allow_credentials=True,
    allow_methods=["*"],  # 允许的 HTTP 方法
    allow_headers=["*"],  # 允许的请求头
)

Status = TypeVar("Status", BatchAttemptStatus, AttemptStatus, IterationStatus, TestStatus)


def format_history(history):
    return "\n".join([
        f"**{x['type']}**:\n {x['content']}\n" for x in history
    ])


def toVO(data, context: dict, lazy=True):
    if isinstance(data, list):
        return [toVO(x, context, lazy) for x in data]

    if not isinstance(data, BaseModel):
        return data

    if lazy:
        if not isinstance(data, AttemptStatus) and not isinstance(data, BatchAttemptStatus):
            return None

    # context
    if isinstance(data, BatchAttemptStatus):
        context['max_retry'] = data.flow_run_request.max_retry

    dict_data: dict = data.model_dump()
    for k, v in data:
        dict_data[k] = toVO(v, context, lazy)

    if isinstance(data, BatchAttemptStatus):
        attempt_type_counter = Counter([x.type for x in data.attempts])
        attempt_type_list = {
            "pass": attempt_type_counter[IterationStatus.Type.PASS],
            "syntax_error": attempt_type_counter[IterationStatus.Type.SYNTAX_ERROR],
            "compile_error": attempt_type_counter[IterationStatus.Type.COMPILE_ERROR],
            "runtime_error": attempt_type_counter[IterationStatus.Type.RUNTIME_ERROR],
            "fail": attempt_type_counter[IterationStatus.Type.FAIL],
        }
        dict_data["duration"] = data.duration
        dict_data["num"] = len(data.attempts)
        dict_data["flow_run_request"] = data.flow_run_request
        start = data.flow_run_request.dataset_start_index
        end = start + data.flow_run_request.dataset_size - 1
        dict_data["no"] = f"{start}-{end}" if start != end else start
        dict_data["status"] = attempt_type_list
        dict_data["start_time"] = datetime.fromtimestamp(data.start_time_ms // 1000).strftime("%Y-%m-%d %H:%M:%S")
        dict_data["end_time"] = datetime.fromtimestamp(data.end_time_ms // 1000).strftime("%Y-%m-%d %H:%M:%S")
        dict_data["duration"] = "{:.2f}s".format(data.duration / 1000)
        dict_data["mode"] = {
            CoverageMode.BRANCH_COVERAGE: "branch",
            CoverageMode.LINE_COVERAGE: "line",
        }[data.mode]

    if isinstance(data, AttemptStatus):
        dict_data["start_time"] = datetime.fromtimestamp((data.start_time_ms or 0) // 1000).strftime("%H:%M:%S")
        dict_data["end_time"] = datetime.fromtimestamp((data.end_time_ms or 0) // 1000).strftime("%H:%M:%S")
        dict_data["duration"] = "{:.2f}s".format(data.duration / 1000)
        dict_data["num"] = len(data.sub_iteration_status or [])
        dict_data["type"] = data.type
        dict_data["exceptions"] = data.exceptions
        covered, total = data.cover_value
        dict_data["value"] = f"{data.value:.2f}"
        dict_data["cover_value"] = f"{covered} / {total}"
        dict_data["history"] = "" if lazy else format_history(data.history)
        dict_data["iteration_status"] = []
        if lazy:
            dict_data["sub_iteration_status"] = []

    if isinstance(data, IterationStatus):
        if lazy:
            return dict_data
        dict_data["start_time"] = datetime.fromtimestamp(data.start_time_ms // 1000).strftime("%H:%M:%S")
        dict_data["end_time"] = datetime.fromtimestamp((data.end_time_ms or 0) // 1000).strftime("%H:%M:%S")
        dict_data["duration"] = "{:.2f}s".format(data.duration / 1000)
        covered, total = data.cover_value
        dict_data["value"] = f"{data.value:.2f}"
        dict_data["cover_value"] = f"{covered} / {total}"
        dict_data["retry"] = f"{data.retry}/{context['max_retry']}"
        dict_data["llm_records"] = [
            {
                'title': f"{x.description} ({x.in_tokens}, {x.out_tokens})",
                'content': f"## prompt \n{format_history(x.prompt)}\n ## response \n{x.response}"
            }
            for x in data.llm_records or []
        ]

    if isinstance(data, TestStatus):
        if lazy:
            return dict_data

        dict_data["branch"] = f"{data.bc} / {data.bt} / {data.br:.2f}"
        dict_data["line"] = f"{data.lc} / {data.lt} / {data.lr:.2f}"
        dict_data["allBranchs"] = data.btall
        dict_data["allLines"] = data.ltall
        dict_data[
            "code"] = f"**执行代码：**\n```java\n{data.test_code}\n```\n\n**修复代码**: \n```java\n{data.fixed_test_code}\n```\n"

        code_diff = None
        if data.test_code and data.fixed_test_code:
            code_diff = '\n'.join(
                list(difflib.Differ().compare(data.test_code.splitlines(), data.fixed_test_code.splitlines())))
        dict_data["code_diff"] = f"```java\n{code_diff}\n```"
        dict_data['type'] = {
            TestStatus.Type.SUCCESS: "成功",
            TestStatus.Type.ERROR: "失败",
            TestStatus.Type.FIX_SUCCESS: "修复成功",
            TestStatus.Type.FIX_ERROR: "修复失败",
        }.get(data.type, "")
    return dict_data


CACHED_DATA = ("", None, {})

@app.get("/task_list_full")
async def get_all_data_full(pageNum: int): # -> int ,list[dict]:
    global CACHED_DATA
    context = {}
    key, origin_data, data = CACHED_DATA
    if key == get_db_key():
        print("cached")
    else:
        _t = time.time()
        origin_data = db.get_all()
        print("get_all", time.time() - _t)
        _t = time.time()
        data = toVO(origin_data, context, lazy=False)
        print("toVO", time.time() - _t)
        CACHED_DATA = (get_db_key(), origin_data, data)
    return {"total": len(data), "data": data[(pageNum - 1) * 5:pageNum * 5], "now_Page":pageNum}
    # return {"total":len(data), "data":data[(pageNum - 1) * 5:pageNum * 5]}
    # return {"total": len(data), "data": [_.pop("attempts", None) for _ in data[(pageNum - 1) * 5:pageNum * 5]]}

@app.get("/task_list")
async def get_all_data(pageNum: int): # -> int ,list[dict]:
    global CACHED_DATA
    context = {}
    key, origin_data, data = CACHED_DATA
    if key == get_db_key():
        print("cached")
    else:
        _t = time.time()
        origin_data = db.get_all()
        print("get_all", time.time() - _t)
        _t = time.time()
        data = toVO(origin_data, context, lazy=False)
        print("toVO", time.time() - _t)
        CACHED_DATA = (get_db_key(), origin_data, data)
    result = []
    for r in data[(pageNum - 1) * 5:pageNum * 5]:
        _ = {}
        _["flow_run_request"] = r["flow_run_request"]
        _["status"] = r["status"]
        _["start_time"] = r["start_time"]
        _["end_time"] = r["end_time"]
        _["now"] = r["now"]
        _["task_name"] = r["task_name"]
        _["doc_id"] = r["doc_id"]
        _["mode"] = r["mode"]
        _["dataset"] = r["dataset"]
        _["duration"] = r["duration"]
        _["num"] = r["num"]
        _["calss_name"] = r["flow_run_request"].calss_name
        result.append(_)
    return {"total": len(data), "data": result, "now_Page":pageNum}
    # return {"total":len(data), "data":data[(pageNum - 1) * 5:pageNum * 5]}
    # return {"total": len(data), "data": [_.pop("attempts", None) for _ in data[(pageNum - 1) * 5:pageNum * 5]]}


CACHED_ITERATION_STATUS = {}
CACHED_ITERATION_STATUS_SIMPLY = {}

@app.get("/delete_folder")
async def delete_folder(class_name: str):
    suffixes_to_delete = [".pkl", ".zip", "_info.json", "_info.md"]
    for root, dirs, files in os.walk(f"{CONFIG.upload_folder}/"):
        for file in files:
            if file==class_name+suffixes_to_delete[0] or file==class_name+suffixes_to_delete[1] or file==class_name+suffixes_to_delete[2] \
                    or file==class_name+suffixes_to_delete[3]:
                file_path = os.path.join(root, file)
                os.remove(file_path)
                print(f"Deleted: {file_path}")
    if os.path.exists(f"{CONFIG.upload_folder}/all_folder.json"):
        with open(f"{CONFIG.upload_folder}/all_folder.json", 'r') as file:
            data = json.load(file)
            file_tree = data.get('fileTreeData', [])
        new_file_tree = [d for d in file_tree if not (d.get("label") == f"{class_name}.zip")]
        data['fileTreeData'] = new_file_tree
        with open(f"{CONFIG.upload_folder}/all_folder.json", 'w') as file:
            json.dump(data, file, indent=4)
    return {"msg": "Successfully deleted", "code": "200"}

@app.get("/delete_task")
async def delete_task(doc_ids: List[int]):
    db = Database()
    db.delete(doc_ids)
    return {"msg": "Successfully deleted", "code": "200"}

@app.get("/iteration_status_simply")
async def get_iteration_status_simply(doc_id: int, pageNum: int):
    global CACHED_ITERATION_STATUS_SIMPLY, CACHED_DATA
    _key, origin_data, _ = CACHED_DATA
    if not origin_data:
        context = {}
        _t = time.time()
        origin_data = db.get_all()
        print("get_all", time.time() - _t)
        _t = time.time()
        data = toVO(origin_data, context, lazy=False)
        print("toVO", time.time() - _t)
        CACHED_DATA = (get_db_key(), origin_data, data)
        _key, origin_data, _ = CACHED_DATA
    datas = []
    # allBC = 0
    # allLC = 0
    # allBranchs = -1
    # allLines = -1
    if get_db_key() != _key:
        CACHED_ITERATION_STATUS_SIMPLY = {}
    for d in _:
        # print(d['doc_id'])
        if d['doc_id'] == doc_id:
            allBC = 0
            allLC = 0
            allBranchs = -1
            allLines = -1
            for aid in range(d['num']):
                key = f"{doc_id}-{aid}"
                if key in CACHED_ITERATION_STATUS_SIMPLY:
                    data = CACHED_ITERATION_STATUS_SIMPLY[key]
                    if int(data["bc"]) > 0:
                        allBC = allBC + int(data["bc"])
                    if int(data["lc"]) > 0:
                        allLC = allLC + int(data["lc"])
                    if allLines < 0 and int(data["allLines"]) > 0:
                        allLines = int(data["allLines"])
                    if allBranchs < 0 and int(data["allBranchs"]) > 0:
                        allBranchs = int(data["allBranchs"])
                else:
                    attempt = d["attempts"][aid]
                    data = attempt["sub_iteration_status"][0]
                    data["clazz"] = attempt["clazz"]
                    data["method"] = attempt["method"]

                    if "sub_test_status" in data and data["sub_test_status"]:
                        data["bc"] = data["sub_test_status"][-1]["bc"]
                        data["bt"] = data["sub_test_status"][-1]["bt"]
                        data["br"] = data["sub_test_status"][-1]["br"]
                        data["lc"] = data["sub_test_status"][-1]["lc"]
                        data["lt"] = data["sub_test_status"][-1]["lt"]
                        data["lr"] = data["sub_test_status"][-1]["lr"]
                        data["allBranchs"] = data["sub_test_status"][-1]["allBranchs"]
                        data["allLines"] = data["sub_test_status"][-1]["allLines"]
                        data["failures"] = data["sub_test_status"][-1]["failures"]
                        data["errors"] = data["sub_test_status"][-1]["errors"]
                        data["skipped"] = data["sub_test_status"][-1]["skipped"]
                        data["passed"] = data["sub_test_status"][-1]["passed"]
                        data["retry"] = data["sub_test_status"][-1]["retry"]
                        data["type"] = data["sub_test_status"][-1]["type"]
                        data["mode"] = data["sub_test_status"][-1]["mode"]
                        if int(data["bc"]) > 0:
                            allBC = allBC + int(data["bc"])
                        if int(data["lc"]) > 0:
                            allLC = allLC + int(data["lc"])
                        if allLines < 0 and int(data["allLines"]) > 0:
                            allLines = int(data["allLines"])
                        if allBranchs < 0 and int(data["allBranchs"]) > 0:
                            allBranchs = int(data["allBranchs"])

                        CACHED_ITERATION_STATUS_SIMPLY[key] = data
                    else:
                        data["type"] = data["type"]
                        data["exception"] = data["exception"]

                data.pop("sub_test_status", None)
                data.pop("test_status", None)
                data.pop("llm_records", None)
                datas.append(data)

    AllBC = -1
    AllLC = -1
    if allBranchs>0:
        AllBC = f"{allBC/allBranchs:.2f}"
    if allLines>0:
        AllLC = f"{allLC/allLines:.2f}"
    return {"total":len(datas), "allBranchs":allBranchs, "allLines":allLines,"allBC":allBC, "allLC":allLC,"AllBC":AllBC,
            "AllLC":AllLC, "datas": datas[(pageNum - 1) * 5:pageNum * 5], "now_Page":pageNum}


@app.get("/iteration_status")
async def get_iteration_status(doc_id: int):
    global CACHED_ITERATION_STATUS, CACHED_DATA
    _key, origin_data, _ = CACHED_DATA
    datas = []
    if get_db_key() != _key:
        CACHED_ITERATION_STATUS = {}
    for d in _:
        # print(d['doc_id'])
        if d['doc_id'] == doc_id:
            for aid in range(d['num']):
                key = f"{doc_id}-{aid}"
                if key in CACHED_ITERATION_STATUS:
                    data = CACHED_ITERATION_STATUS[key]
                else:
                    attempt = d["attempts"][aid]
                    data = attempt["sub_iteration_status"][0]
                    data["clazz"] = attempt["clazz"]
                    data["method"] = attempt["method"]
                    CACHED_ITERATION_STATUS[key] = data
                datas.append(data)
    return {"total":len(datas),"datas":datas}
    # key = f"{doc_id}-{aid}"
    # if key in CACHED_ITERATION_STATUS:
    #     data = CACHED_ITERATION_STATUS[key]
    # else:
    #     bas = [x for x in origin_data if x.doc_id == doc_id][0]
    #     attempts = bas.attempts
    #     attempt = [x for x in attempts if x.idx == aid][0]
    #     data = attempt.sub_iteration_status
    #
    #     data = toVO(data, {
    #         "max_retry": bas.flow_run_request.max_retry
    #     }, lazy=False)  # cpu heavy
    #
    #     CACHED_ITERATION_STATUS[key] = data
    # return data


from fastapi import UploadFile
import shutil

@app.get("/all_folder")
async def all_folder():
    import json
    if not os.path.exists(f"{CONFIG.upload_folder}/all_folder.json"):
        with open(f"{CONFIG.upload_folder}/all_folder.json", 'w') as f:
            f.write('{"fileTreeData":[]}') # 写入空的 JSON 对象
            return {"fileTreeData":[]}
    with open(f"{CONFIG.upload_folder}/all_folder.json", 'r') as file:
        data = json.load(file)
    file_tree = data.get('fileTreeData', [])
    if file_tree is None:
        file_tree = []
    return {"fileTreeData":file_tree}


@app.post("/upload")
async def upload_file(file: UploadFile):
    return await inner_upload_file(file)

@app.post("/uploadByFilepath")
async def upload_fileByFilepath(filepath: str = Form(...)):
    """
    接收文件路径并上传文件
    :param filepath: 本地文件路径（通过表单传递）
    :return: 上传结果或 JSON 文件内容，格式为 {"msg": "message", "code": "status_code"}
    """
    # 检查文件是否存在
    if not os.path.exists(filepath):
        return {"msg": "File not found", "code": "404"}

    try:
        # 读取本地文件内容
        with open(filepath, 'rb') as f:
            file_content = f.read()

        # 获取文件名
        file_name = os.path.basename(filepath)

        # 将文件内容包装成 UploadFile 对象
        upload_file = UploadFile(
            filename=file_name,
            file=BytesIO(file_content),
            size=len(file_content)
        )

        # 调用 inner_upload_file 方法
        response = await inner_upload_file(upload_file)
        print(response.get("code"))
        print('~~~~~~~~~~~~~~~~~~~~~')
        # 如果状态码为 200，读取并返回 file_name.json（去掉 .zip 后缀）
        if response.get("code") == "200":
            # 去掉 .zip 后缀
            json_file_name = file_name.replace(".zip", "")
            json_file_path = f"{CONFIG.upload_folder}/{json_file_name}_info.json"
            if os.path.exists(json_file_path):
                with open(json_file_path, 'r') as json_file:
                    json_content = json_file.read()
                return {"msg": json_content, "code": "200"}
            else:
                return {"msg": "JSON file not found", "code": "404"}
        else:
            return response

    except Exception as e:
        return {"msg": f"An error occurred: {str(e)}", "code": "500"}

async def inner_upload_file(file: UploadFile):
    if file.size == 0:
        return {"msg": "empty file", "code": "400"}
    #zzw
    # if file.size / 1024 / 1024 >= 50:
    #     return {"msg": "not support file size > 50M", "code": "400"}
    origin_name = file.filename.split('.')[0]
    fp = f"{CONFIG.upload_folder}/{origin_name}_upload_{time.time_ns()}.zip"
    # 注释掉用于直接覆盖原本的文件
    # if os.path.exists(f"{CONFIG.upload_folder}/{origin_name}.zip"):
    #     for i in range(2, 100000):
    #         if not os.path.exists(f"{CONFIG.upload_folder}/{origin_name}_{i}.zip"):
    #             origin_name = f"{origin_name}_{i}"
    #             break
    if not os.path.exists(f"{CONFIG.upload_folder}/all_folder.json"):
        with open(f"{CONFIG.upload_folder}/all_folder.json", 'w') as f:
            f.write('{"fileTreeData":[]}') # 写入空的 JSON 对象
    if file.filename.endswith(".zip"):
        with open(fp, 'wb') as buffer:
            shutil.copyfileobj(file.file, buffer)
    elif file.filename.endswith(".java"):
        with zipfile.ZipFile(fp, 'w', zipfile.ZIP_DEFLATED) as new_zip_ref:
            new_zip_ref.writestr(f"/src/main/java/{file.filename}", file.file.read())
    else:
        return {"msg": "not .zip or .java file", "code": "400"}
    try:
        process_zip_dataset(fp, origin_name)

    except Exception as e:
        from traceback import format_exc
        print(format_exc())
        os.remove(fp)
        return {"msg": f"error: {e}", "code": "400"}

    os.remove(fp)  # remove upload file
    return {"msg": origin_name, "code": "200"}

@app.post("/get_method_code")
async def get_method_code(
    pkg: str = Form(...),  # 使用 Form 声明参数
    className: str = Form(...),
    methodName: str = Form(...),
    dataset_name: str = Form(...)
):
    dataset_name = os.path.basename(dataset_name)
    with open(f"{CONFIG.dataset_folder}/{dataset_name}.pkl", "rb") as f:
        raw_dataset = pickle.load(f)
        dataset = Dataset(**raw_dataset)
    for class_info in dataset:
        if class_info.package_reference==pkg and class_info.class_name==className:
            for method_info in class_info:
                if method_info.signature==methodName:
                    return {"source_method_code": method_info.content,
                            "source_class_code": class_info.content,
                            "start": method_info.start, "end": method_info.end,
                            "code": "200"}
    return {"message": "Fail get code!!!", "code": "400"}

@app.post("/run_task_static")
async def run_task_static(
        source_class_code: str = Form(...),
        methodName: str = Form(...),
        className: str = Form(...)
):
    request = FlowRunRequest()
    request.llm_config.api_base = "https://aigptx.top/v1"
    request.llm_config.api_key = "sk-tItBnQBV68bBF5FA5fa3T3BlBkFJa236B6Fb67a24C0483A8"
    request.cache_key = str(int(time.time()))
    request.dataset_start_index = 0
    request.dataset_size = 999999
    request.auto_fix = True

    res = await unit_test_static(source_class_code, methodName, className, request)
    return {"code": "200", "taskCode": f"```java\n{res}\n```"}

from fastapi.responses import JSONResponse
@app.post("/run_task_dynamics")
async def run_task_dynamics(
        pkg: str = Form(...),
        methodName: str = Form(...),
        className: str = Form(...),
        jdkVersion: str = Form(...),
        projectType: str = Form(...),
        typeVersion: str = Form(...),
        dataset_name: str = Form(...)
):
    dataset_name = os.path.basename(dataset_name)
    with open(f"{CONFIG.dataset_folder}/{dataset_name}.pkl", "rb") as f:
        raw_dataset = pickle.load(f)
        dataset = Dataset(**raw_dataset)
    def method(dataset, pkg, className, methodName):
        for class_info in dataset:
            if class_info.package_reference == pkg and class_info.class_name == className:
                for method_info in class_info:
                    if method_info.signature == methodName:
                        return class_info, method_info
    class_info, method_info = method(dataset, pkg, className, methodName)
    request = FlowRunRequest()
    request.llm_config.api_base = "https://aigptx.top/v1"
    request.llm_config.api_key = "sk-tItBnQBV68bBF5FA5fa3T3BlBkFJa236B6Fb67a24C0483A8"
    request.cache_key = str(int(time.time()))
    request.dataset_start_index = 0
    request.dataset_size = 999999
    request.auto_fix = True

    clover_request = CloverTestRequest(**request.model_dump())

    class_name = class_info.class_name
    method_name = method_info.signature

    clover_request.source_class_name = class_name
    clover_request.source_code = class_info.content
    clover_request.compressed_source_code = method_info.compressed_content
    clover_request.source_code_tokens = class_info.tokens
    clover_request.flow_run_name = f"{class_name}#{method_name}"
    clover_request.source_function_name = method_name
    clover_request.package_reference = class_info.package_reference
    clover_request.dataset_name = dataset_name
    clover_request.is_pru = request.is_pru
    clover_request.source_function_start = method_info.start
    clover_request.source_function_end = method_info.end

    template_folder = CONFIG.bc_template_folder if request.mode == CoverageMode.BRANCH_COVERAGE else CONFIG.lc_template_folder
    clover_request.system_prompt_template = open(f"{template_folder}/system_prompt.txt").read()
    clover_request.init_prompt_template = open(f"{template_folder}/init_prompt.txt").read()
    clover_request.analysis_prompt_template = open(f"{template_folder}/analysis_prompt.txt").read()
    clover_request.success_prompt_template = open(f"{template_folder}/success_prompt.txt").read()
    clover_request.failure_prompt_template = open(f"{template_folder}/failure_prompt.txt").read()
    clover_request.error_prompt_template = open(f"{template_folder}/error_prompt.txt").read()
    clover_request.pru_prompt_template = open(f"{template_folder}/pru_prompt.txt").read()
    clover_request.pru_init_prompt_template = open(f"{template_folder}/pru_init_prompt.txt").read()
    clover_request.pru_System_prompt_template = open(f"{template_folder}/pru_System_prompt.txt").read()
    clover_request.jdkVersion = jdkVersion
    clover_request.projectType = projectType
    clover_request.typeVersion = typeVersion
    try:
        attemptStatus:AttemptStatus = await unit_test_dynamics(clover_request)
        # 读取并解析 XML 文件
        xml_file_path = f"{PROJECT_ROOT}/project/{clover_request.dataset_name}/target/site/clover/clover.xml"  # 替换为 a.xml 文件的实际路径
        coverage_info = parse_clover_xml(xml_file_path,clover_request.package_reference,
                                         class_name,clover_request.source_function_start,clover_request.source_function_end)
        xml_data = {}
        if coverage_info is not None:
            print("Coverage Information:")
            for line in coverage_info:
                xml_data[line["num"]] = {
                    "num": int(line["num"]) - clover_request.source_function_start,
                    "count": int(line["count"]) if line["count"] else 0,
                    "type": line["type"],
                    "truecount": int(line["truecount"]) if line["truecount"] else 0,
                    "falsecount": int(line["falsecount"]) if line["falsecount"] else 0
                }
        else:
            print("No coverage information found.")

        print(xml_data)

        # 返回 JSON 响应
        return JSONResponse(content={
            "code": 200,
            "testCode": f"```java\n{attemptStatus.test_code}\n```",
            # "testCode": f"```java\n\n```",
            # "br": 1,
            "br": attemptStatus.value,
            # "LLM_History": "attemptStatus.history",
            "LLM_History": attemptStatus.history,
            "coverageData": xml_data  # 插入 XML 数据
        })
        # return {"code": 200, "testCode": f"```java\n{attemptStatus.test_code}\n```", "br": attemptStatus.value, "LLM_History": attemptStatus.history}
    except Exception as e:
        return {"message": "Fail generate code!!!", "code": "400", "error": str(e), "LLM_History": attemptStatus.history}

@app.get("/download-file")
async def download_file(filename: str):
    file_path = os.path.join(PROJECT_ROOT, filename)
    if not os.path.exists(file_path):
        raise HTTPException(status_code=404, detail="文件不存在")
    return FileResponse(file_path, media_type='application/octet-stream', filename=filename)


@app.post("/run_task")
async def run_task(json: dict):
    request = FlowRunRequest()
    request.llm_config.api_base = json["api_base"]
    request.llm_config.api_key = json["api_key"]
    request.cache_key = str(int(time.time()))
    request.dataset_name = json["dataset_name"]
    request.dataset_start_index = 0
    request.dataset_size = 999999
    request.calss_name = json["class_name"]
    request.llm_config.temperature = json["temperature"]
    request.llm_config.model = json["model"]
    # request.max_iteration = 1
    # request.max_retry = 1
    # request.max_fix = 1
    # request.mode = CoverageMode.BRANCH_COVERAGE
    request.auto_fix = True
    request.llm_config.request_timeout = json["request_timeout"]
    # await unit_test_dataset(request=request)
    task = asyncio.create_task(unit_test_dataset(request=request))
    return {"message": "Task started in the background"}


# get dataset list
@app.get("/dataset")
async def get_dataset_list(pageNum: int):
    dataset_list = []
    num = 0
    for file in os.listdir(CONFIG.dataset_folder):
        if file.endswith(".json"):
            # 判断是否有同名的pkl和zip文件
            file_name = file.split("_info.")[0]
            pkl_file = f"{CONFIG.dataset_folder}/{file_name}.pkl"
            zip_file = f"{CONFIG.dataset_folder}/{file_name}.zip"
            if os.path.exists(pkl_file) and os.path.exists(zip_file):
                info = [
                    dict(idx=i, **x)
                    for i,x in enumerate(json.loads(open(f"{CONFIG.dataset_folder}/{file}", "r").read()))
                ]
                # 形成dataset信息
                dataset_info = {
                    "name": file_name,
                    "size": os.path.getsize(zip_file) + os.path.getsize(pkl_file),
                    "upload_time": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(os.path.getctime(zip_file))),
                    "focal_method": len(info),
                    "info": info
                }
                dataset_list.append(dataset_info)
                dataset_list.sort(key=lambda x: x["upload_time"])
    return {"total": len(dataset_list), "data": dataset_list[(pageNum - 1) * 5:pageNum * 5], "now_Page":pageNum}


# export PYTHONPATH=$PYTHONPATH:~/GPT-Java-Tester
if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=25734)
