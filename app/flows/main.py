import pickle
import sys
import time
import xml.etree.ElementTree as ET
import tiktoken
from langchain_community.chat_message_histories import ChatMessageHistory
from langchain_core.messages import SystemMessage
from langchain_openai.chat_models import ChatOpenAI
from prefect import flow, Flow, State, get_run_logger
import asyncio
from prefect.artifacts import create_markdown_artifact, create_table_artifact
from prefect.client.schemas import FlowRun
from prefect import runtime, serve

from app.database import Database
from app.flows.decorators import add_test_controller
from app.tasks.unit_test import CloverTestExecutor, unzip_dataset_TASK
from app.utils import *
from app.constants import *
from app.exceptions import ApiException
from app.allocator import ALLOCATOR, ALLOCATOR_AGENT
from app.tasks import *
from app.classes import CloverTestRequest, TestController, Markdown, Dataset, WorkerPool, FlowRunRequest, LLMRecord, \
    IterationStatus, AttemptStatus, BatchAttemptStatus, Template, TestStatus


async def finally_hook(flow: Flow, flow_run: FlowRun, state: State):
    await ALLOCATOR.release_project_path(str(flow_run.id))

async def finally_hook_dynamics(flow: Flow, flow_run: FlowRun, state: State):
    await ALLOCATOR_AGENT.release_project_path(str(flow_run.id))

@flow(name="UnitTest",
      retries=0,
      on_completion=[finally_hook],
      on_cancellation=[finally_hook],
      on_crashed=[finally_hook],
      on_failure=[finally_hook],
      version="0.0.1",
      flow_run_name="{request.flow_run_name}"
      )
@add_test_controller
async def unit_test(request: CloverTestRequest, test_controller: TestController):
    flow_id = runtime.flow_run.get_id()
    logger = get_run_logger()

    logger.info(f"Running Dataset Id: {request.dataset_id}")

    # 分配资源
    project_path = await ALLOCATOR.allocate_project_path(flow_id=flow_id)
    logger.info(f"资源分配: {project_path}")

    # 初始化LLM交互对象
    llm_config = request.llm_config
    llm = ChatOpenAI(openai_api_base=llm_config.api_base,
                     openai_api_key=llm_config.api_key,
                     model_name=llm_config.model,
                     streaming=False,
                     max_retries=1,
                     model_kwargs=dict(seed=llm_config.seed,
                                       frequency_penalty=llm_config.frequency_penalty),
                     request_timeout=llm_config.request_timeout,
                     verbose=True,
                     temperature=llm_config.temperature)

    # 初始化clover执行器
    executor: CloverTestExecutor = init_clover_executor_TASK(request, project_path)
    await executor.process_init()

    # 解压数据集
    await unzip_dataset_TASK(request.dataset_name, project_path)

    # 编译项目
    await compile_java_project_TASK(executor)

    # 分析代码 (暂时不用)
    code_analysis_module = """
    if "code_analysis" in request.init_prompt_template:
        logger.info("分析代码中...")
        prompt = [
            AIMessage(content=request.analysis_prompt_template),
            HumanMessage(content=request.source_code)
        ]
        llm_record: LLMRecord = await llm_call_TASK(llm=llm, prompt=prompt, cache_key=request.cache_key,
                                                    description="code-analysis")
        code_analysis: str = llm_record.response
        executor.code_analysis = code_analysis
        logger.info("LLM分析代码完成")
    """

    # 初始化prompt模版
    context = executor.__dict__.copy()
    if request.source_code_tokens >= 12000:
        context["source_code"] = request.compressed_source_code  # 使用压缩后的代码进行prompt
    system_prompt: str = Template(request.system_prompt_template).format(context)
    init_prompt: str = Template(request.init_prompt_template).format(context)

    # 初始化history
    test_controller.add_system_message(system_prompt)
    test_controller.add_user_message(init_prompt)


    loop = test_controller.loop
    try:
        for index, iteration_status in enumerate(loop):

            flag = 1
            pru_code = None
            mutation_mes = None

            iteration_status: IterationStatus = iteration_status
            llm_record: LLMRecord = await llm_call_TASK(llm=llm,
                                                        prompt=test_controller.messages(),
                                                        cache_key=request.cache_key,
                                                        description=f"{loop.iteration_count}-{loop.retry_count}")
            llm_response = llm_record.response
            iteration_status.add_llm_record(llm_record)
            test_controller.add_ai_message(llm_record.response)
            # 提取代码块
            lang = "java"
            new_test_code = extract_codeblock(llm_response, lang=lang)

            if new_test_code is None:
                logger.error(f"extract_codeblock can't fount lang={lang}: {llm_response}")
                test_controller.add_user_message(request.no_code_reply)
                loop.retry(IterationStatus.Type.SYNTAX_ERROR)
                continue

            # 更新测试用例
            executor.try_insert_test_methods(new_test_code)
            executor.save_test_code()

            # 检查语法错误
            try:
                assert executor.test_code is not None
                syntax_java_code(executor.test_code)
            except ApiException as e:
                logger.exception(e)
                test_controller.add_user_message(request.syntax_error_reply)
                loop.retry(IterationStatus.Type.SYNTAX_ERROR)
                continue

            executor.save_test_code()

            # print(f"```java\n{executor.test_code}\n```")

            # 测试编译是否通过
            # fix CE up to 3 times
            for i in range(3):
                if not request.fix_compile_error:
                    break
                try:
                    await executor.test_compile()
                except ApiException as e:
                    logger.warning(f"fix compile error {i + 1}/3...")
                    # [import class1, import class2, ...]
                    unimport_classes: list = get_class_imports(executor.project_absolute_path, e.error_msg)
                    if unimport_classes:
                        executor.add_imports(unimport_classes)
                        executor.save_test_code()
                        # print('~~~~~~~~~~~~~~~~~~~~~~~~~~')
                        # print(f"```java\n{executor.test_code}\n```")
                        continue
                    else:
                        break  # 不包含 class 类型的 can't find symbol 错误
                break
            # 执行测试用例
            logger.info("executing the test code...")
            try:
                status, state = await run_test_TASK(executor, description=f"iter-{loop.iteration_count}")
                status: TestStatus = status
                status.type = TestStatus.Type.SUCCESS
                status.retry = loop.retry_count
                iteration_status.add_test_status(status)

            # compile error
            except ApiException as e:
                logger.error(e.error_msg)
                if e.error_code == ExceptionCode.COMPILE_ERROR:
                    error_message = e.error_msg

                    test_controller.add_user_message(
                        generate_compile_error_feedback(executor.test_filepath, e.error_msg)
                    )
                    _status: TestStatus = TestStatus(mode=request.mode)
                    _status.type = TestStatus.Type.ERROR
                    _status.retry = loop.retry_count
                    _status.test_code = executor.test_code
                    iteration_status.add_test_status(_status, invalid=True)
                    executor.test_code = None  # 清空测试用例，重新来过
                    loop.retry(IterationStatus.Type.COMPILE_ERROR)
                    continue
                else:
                    raise e

            # 修复测试用例
            fixed_times = 0
            while request.auto_fix and (status.errors + status.failures > 0) and request.max_fix - fixed_times > 0:
                if status.test_code == status.fixed_test_code:  # fix doesn't work
                    break
                fixed_times += 1
                logger.warning(
                    f"{status.failures} failures or {status.errors} errors detected, try to fixing... ({fixed_times}/{request.max_fix})!")
                # execute test code
                try:
                    status, state, = await run_test_TASK(executor, status.fixed_test_code,
                                                         description=f"fix-{fixed_times}")
                    status: TestStatus = status
                    status.type = TestStatus.Type.FIX_SUCCESS
                    status.retry = loop.retry_count
                    iteration_status.add_test_status(status)

                except Exception as e:
                    logger.exception(e)
                    iteration_status.exception = ExceptionCode.FIX_ERROR
                    _status: TestStatus = TestStatus(mode=request.mode)
                    _status.type = TestStatus.Type.FIX_ERROR
                    _status.retry = loop.retry_count
                    _status.test_code = status.fixed_test_code
                    executor.test_code = status.test_code  # 回退
                    iteration_status.add_test_status(_status, invalid=True)
                    break

            # 结果包含错误
            if status.failures + status.errors > 0:
                logger.warning(f"failures or errors detected, try to fix in next iteration!")
                loop.retry(IterationStatus.Type.RUNTIME_ERROR)
            else:
                # 结果不包含错误, 压缩token
                test_controller.compress_history()

                if status.value>0 and status.value!=1 and request.is_pru: # 如果覆盖率不为1，才会进入到剪枝的流程
                    # 解析源代码
                    branch_covered_result, line_covered_result = executor._parse_clover_report_new()
                    pru_system_prompt: str = request.pru_System_prompt_template
                    pru_init_prompt: str = request.pru_init_prompt_template.format(source_branch_code=branch_covered_result,
                                                                                                                 source_line_code=line_covered_result)
                    history = ChatMessageHistory()
                    history.add_message(SystemMessage(content=pru_system_prompt))
                    history.add_user_message(pru_init_prompt)
                    llm_record: LLMRecord = await llm_call_TASK(llm=llm,
                                                                prompt=history.messages,
                                                                cache_key=str(int(time.time())),
                                                                description=f"{loop.iteration_count}-{loop.retry_count}")
                    llm_response = llm_record.response
                    # 提取代码块
                    lang = "java"
                    pru_code = extract_codeblock(llm_response, lang=lang)
                    if pru_code is None:
                        logger.error(f"extract_codeblock can't fount lang={lang}: {llm_response}")
                        # test_controller.add_user_message(request.no_code_reply)
                        # loop.retry(IterationStatus.Type.SYNTAX_ERROR)
                        # continue
                    else:
                        def append_java_code_to_markdown(file_path, pru_init_prompt, java_code):
                            # 定义Java代码块的格式
                            java_code_block = f"```java\n{java_code}\n```\n"

                            # 尝试打开文件以追加模式 ('a') 读取，如果文件不存在会引发 FileNotFoundError
                            try:
                                with open(file_path, 'r') as file:
                                    existing_content = file.read()
                            except FileNotFoundError:
                                # 如果文件不存在，初始化内容为空字符串
                                existing_content = ""

                            # 将新的Java代码块添加到现有内容后面
                            updated_content = existing_content + pru_init_prompt + "\n" +java_code_block

                            # 将更新后的内容写回文件
                            with open(file_path, 'w') as file:
                                file.write(updated_content)
                        # append_java_code_to_markdown(CONFIG.prupath, pru_code)
                        append_java_code_to_markdown(f"output/pru_{request.source_class_name}.md" , pru_init_prompt, pru_code)
                        logger.info(f"剪枝进行~~~")
                        flag = 2

                elif status.value == 1 and request.is_mutation:
                    # 获取变异测试的报告信息
                    mutation_data, mr = await executor.test_mutation() # 运行变异测试
                    status.md = mr
                    iteration_status.add_test_status(status)
                    if len(mutation_data) > 0:
                        mutation_mes = "| Line Number | Method Name | Mutation Status | Mutation Description |\n|------|------|----------|\n"
                        for row in mutation_data:
                            mutation_mes += f"| {row['Line Number']} | '{executor.source_function_name}' | `{row['Mutation Status']}` | `{row['Mutation Description']}` |\n"
                        flag = 3
                    logger.info(f"变异驱动~~~")



            # 替换历史消息
            test_controller.replace_last_message(f"```java\n{executor.test_code}\n```")

            # 生成feedback
            if loop.has_next_iter():
                feedback = get_feedback(request, status, state,flag,pru_code, mutation_mes)
                flag = 1
                logger.info("feedback~~~~~~~~~~~~~~~~~~~~~~")
                logger.info(feedback)
                test_controller.add_user_message(feedback)
            # elif not loop.is_fullCov() and loop.pru_flag:
            #     feedback = get_feedback(request, status, state)
            #     test_controller.add_user_message(feedback)



        # end for

        # 后置检查操作
        ecf = [
            len(loop.iterations) == 0,
            loop.iterations[-1].type is None
        ]
        for i, e in enumerate(ecf):
            if e:
                logger.error(f"Judge Unknown Error: {i}")
                raise ApiException(ExceptionCode.UNKNOWN_ERROR, "Judge Unknown Error")

    except ApiException as e:
        raise e
    finally:
        # expose failure and error manually
        DO_NOT_USE = """
            if status.failures + status.errors > 0:
            logger.warning("removing invalid test cases...")
            test_code = remove_invalid_testcase(
                clover_test_js_path=executor.clover_test_js_path,
                test_code=executor.test_code
            )
            logger.warning("re-run the test code...")
            status, state = await run_test_TASK(executor, test_code, description=f"final-fix")
            test_controller.set_status(status)
            test_controller.try_update_code(executor.test_code)
        """

@flow(name="UnitTest_dynamics",
      retries=0,
      on_completion=[finally_hook_dynamics],
      on_cancellation=[finally_hook_dynamics],
      on_crashed=[finally_hook_dynamics],
      on_failure=[finally_hook_dynamics],
      version="0.0.1",
      flow_run_name="{request.flow_run_name}_dynamics"
      )
@add_test_controller
async def unit_test_dynamics(request: CloverTestRequest,test_controller: TestController):
    flow_id = runtime.flow_run.get_id()
    logger = get_run_logger()

    logger.info(f"Running Dataset Name: {request.dataset_name}")

    #创建执行的空间
    project_path = f"{PROJECT_ROOT}/project/{request.dataset_name}"

    # 分配资源
    project_path = await ALLOCATOR_AGENT.allocate_project_path(flow_id=flow_id, fixed_path=project_path)
    logger.info(f"资源分配: {project_path}")

    # 初始化LLM交互对象
    llm_config = request.llm_config
    llm = ChatOpenAI(openai_api_base=llm_config.api_base,
                     openai_api_key=llm_config.api_key,
                     model_name=llm_config.model,
                     streaming=False,
                     max_retries=1,
                     model_kwargs=dict(seed=llm_config.seed,
                                       frequency_penalty=llm_config.frequency_penalty),
                     request_timeout=llm_config.request_timeout,
                     verbose=True,
                     temperature=llm_config.temperature)

    # 解压数据集
    await unzip_dataset_TASK(request.dataset_name, project_path)

    #设置pom.xml的依赖
    import app.utils.maven_pom
    app.utils.maven_pom.add_clover_plugin(f"{project_path}/pom.xml")

    # 初始化clover执行器
    executor: CloverTestExecutor = init_clover_executor_TASK(request, project_path)

    #环境构建
    # try:
    #     if request.jdkVersion == "JDK 8":
    #         await executor._run_command("set JAVA_HOME=D:/jdk")
    #     elif request.jdkVersion == "JDK 11":
    #         await executor._run_command("set JAVA_HOME=D:/jdk11")
    #     elif request.jdkVersion == "JDK 17":
    #         await executor._run_command("set JAVA_HOME=D:/jdk17")
    #     await executor._run_command("set Path=%JAVA_HOME%/bin;%Path%")
    # except Exception as e:
    #     raise ApiException(ExceptionCode.INIT_ERROR, f"设置环境失败！！！", e)

    try:
        await executor.process_init_dynamics()
    except ApiException as e:
        raise ApiException(ExceptionCode.INIT_ERROR, f"TestExecutor init error", e)
    except Exception as e:
        raise ApiException(ExceptionCode.INIT_ERROR, f"TestExecutor init error", e)


    # 编译项目
    try:
        await compile_java_project_TASK(executor)
    except ApiException as e:
        raise ApiException(ExceptionCode.COMPILE_ERROR, f"Compile error! Check your code and try again.")
    except Exception as e:
        raise ApiException(ExceptionCode.COMPILE_ERROR, f"Compile error! Check your code and try again.")

    # 初始化prompt模版
    context = executor.__dict__.copy()
    if request.source_code_tokens >= 12000:
        context["source_code"] = request.compressed_source_code  # 使用压缩后的代码进行prompt
    system_prompt: str = Template(request.system_prompt_template).format(context)
    init_prompt: str = Template(request.init_prompt_template).format(context)

    # 初始化history
    test_controller.add_system_message(system_prompt)
    test_controller.add_user_message(init_prompt)

    loop = test_controller.loop
    fullMessage = None
    try:
        for index, iteration_status in enumerate(loop):

            flag = False
            pru_code = None
            br = executor.br

            iteration_status: IterationStatus = iteration_status
            llm_record: LLMRecord = await llm_call_TASK(llm=llm,
                                                        prompt=test_controller.messages(),
                                                        cache_key=request.cache_key,
                                                        description=f"{loop.iteration_count}-{loop.retry_count}")
            llm_response = llm_record.response
            iteration_status.add_llm_record(llm_record)
            test_controller.add_ai_message(llm_record.response)
            # 提取代码块
            lang = "java"
            new_test_code = extract_codeblock(llm_response, lang=lang)

            if new_test_code is None:
                logger.error(f"extract_codeblock can't fount lang={lang}: {llm_response}")
                test_controller.add_user_message(request.no_code_reply)
                loop.retry(IterationStatus.Type.SYNTAX_ERROR)
                continue

            # 更新测试用例
            executor.try_insert_test_methods(new_test_code)
            executor.save_test_code()

            # 检查语法错误
            try:
                assert executor.test_code is not None
                syntax_java_code(executor.test_code)
            except ApiException as e:
                logger.exception(e)
                test_controller.add_user_message(request.syntax_error_reply)
                loop.retry(IterationStatus.Type.SYNTAX_ERROR)
                continue

            executor.save_test_code()

            # 测试编译是否通过
            # fix CE up to 3 times
            for i in range(3):
                if not request.fix_compile_error:
                    break
                try:
                    await executor.test_compile()
                except ApiException as e:
                    logger.warning(f"fix compile error {i + 1}/3...")
                    # [import class1, import class2, ...]
                    unimport_classes: list = get_class_imports(executor.project_absolute_path, e.error_msg)
                    if unimport_classes:
                        executor.add_imports(unimport_classes)
                        executor.save_test_code()
                        continue
                    else:
                        break  # 不包含 class 类型的 can't find symbol 错误
                break
            # 执行测试用例
            logger.info("executing the test code...")
            try:
                status, state = await run_test_TASK(executor, description=f"iter-{loop.iteration_count}")
                status: TestStatus = status
                status.type = TestStatus.Type.SUCCESS
                status.retry = loop.retry_count
                iteration_status.add_test_status(status)

            # compile error
            except ApiException as e:
                logger.error(e.error_msg)
                if e.error_code == ExceptionCode.COMPILE_ERROR:
                    error_message = e.error_msg
                    test_controller.add_user_message(
                        generate_compile_error_feedback(executor.test_filepath, e.error_msg)
                    )
                    _status: TestStatus = TestStatus(mode=request.mode)
                    _status.type = TestStatus.Type.ERROR
                    _status.retry = loop.retry_count
                    _status.test_code = executor.test_code
                    iteration_status.add_test_status(_status, invalid=True)
                    executor.test_code = None  # 清空测试用例，重新来过
                    loop.retry(IterationStatus.Type.COMPILE_ERROR)
                    continue
                else:
                    raise e

            # 修复测试用例
            fixed_times = 0
            while request.auto_fix and (status.errors + status.failures > 0) and request.max_fix - fixed_times > 0:
                if status.test_code == status.fixed_test_code:  # fix doesn't work
                    break
                fixed_times += 1
                logger.warning(
                    f"{status.failures} failures or {status.errors} errors detected, try to fixing... ({fixed_times}/{request.max_fix})!")
                # execute test code
                try:
                    status, state, = await run_test_TASK(executor, status.fixed_test_code,
                                                         description=f"fix-{fixed_times}")
                    status: TestStatus = status
                    status.type = TestStatus.Type.FIX_SUCCESS
                    status.retry = loop.retry_count
                    iteration_status.add_test_status(status)

                except Exception as e:
                    logger.exception(e)
                    iteration_status.exception = ExceptionCode.FIX_ERROR
                    _status: TestStatus = TestStatus(mode=request.mode)
                    _status.type = TestStatus.Type.FIX_ERROR
                    _status.retry = loop.retry_count
                    _status.test_code = status.fixed_test_code
                    executor.test_code = status.test_code  # 回退
                    iteration_status.add_test_status(_status, invalid=True)
                    break

            # 结果包含错误
            if status.failures + status.errors > 0:
                logger.warning(f"failures or errors detected, try to fix in next iteration!")
                loop.retry(IterationStatus.Type.RUNTIME_ERROR)
            else:
                # 结果不包含错误, 压缩token
                test_controller.compress_history()
                executor.br = status.value


            # 替换历史消息
            test_controller.replace_last_message(f"```java\n{executor.test_code}\n```")

            # 生成feedback
            fullMessage = test_controller.full_messages()
            if loop.has_next_iter():
                feedback = get_feedback(request, status, state,flag,pru_code)
                logger.info("feedback~~~~~~~~~~~~~~~~~~~~~~")
                logger.info(feedback)
                test_controller.add_user_message(feedback)
            # elif not loop.is_fullCov() and loop.pru_flag:
            #     feedback = get_feedback(request, status, state)
            #     test_controller.add_user_message(feedback)



        # end for

        # 后置检查操作
        ecf = [
            len(loop.iterations) == 0,
            loop.iterations[-1].type is None
        ]
        for i, e in enumerate(ecf):
            if e:
                logger.error(f"Judge Unknown Error: {i}")
                raise ApiException(ExceptionCode.UNKNOWN_ERROR, "Judge Unknown Error")
        return executor.test_code, fullMessage
    except ApiException as e:
        raise e
    finally:
        # expose failure and error manually
        DO_NOT_USE = """
            if status.failures + status.errors > 0:
            logger.warning("removing invalid test cases...")
            test_code = remove_invalid_testcase(
                clover_test_js_path=executor.clover_test_js_path,
                test_code=executor.test_code
            )
            logger.warning("re-run the test code...")
            status, state = await run_test_TASK(executor, test_code, description=f"final-fix")
            test_controller.set_status(status)
            test_controller.try_update_code(executor.test_code)
        """

async def unit_test_static(source_class_code, methodName, className, request: FlowRunRequest = FlowRunRequest()):

    # 初始化LLM交互对象
    llm_config = request.llm_config
    llm = ChatOpenAI(openai_api_base=llm_config.api_base,
                     openai_api_key=llm_config.api_key,
                     model_name=llm_config.model,
                     streaming=False,
                     max_retries=1,
                     model_kwargs=dict(seed=llm_config.seed,
                                       frequency_penalty=llm_config.frequency_penalty),
                     request_timeout=llm_config.request_timeout,
                     verbose=True,
                     temperature=llm_config.temperature)

    # 初始化prompt模版
    print("初始化prompt模版")
    template_folder = CONFIG.bc_template_folder if request.mode == CoverageMode.BRANCH_COVERAGE else CONFIG.lc_template_folder
    system_prompt_template = open(f"{template_folder}/system_prompt.txt").read()
    init_prompt_template = open(f"{template_folder}/init_prompt.txt").read()
    system_prompt: str = system_prompt_template.format()
    init_prompt: str = init_prompt_template.format(source_code=source_class_code,
                                                   source_function_name=methodName,
                                                   source_class_name=className)

    # 初始化history
    print("初始化history")
    history = ChatMessageHistory()
    history.add_message(SystemMessage(content=system_prompt))
    history.add_user_message(init_prompt)
    try:
        for i in range(3):
            llm_record: LLMRecord = await llm_call_TASK(llm=llm,
                                                        prompt=history.messages,
                                                        cache_key=request.cache_key)
            llm_response = llm_record.response
            # 提取代码块
            print("提取代码块")
            lang = "java"
            new_test_code = extract_codeblock(llm_response, lang=lang)

            if new_test_code is None:
                print(f"extract_codeblock can't fount lang={lang}: {llm_response}")
                continue

            # 检查语法错误
            try:
                assert new_test_code is not None
                syntax_java_code(new_test_code)
            except ApiException as e:
                print().exception(e)
                continue
            print(new_test_code)
            return new_test_code
    except ApiException as e:
        raise e


@flow(name="UnitTest-Dataset", persist_result=True)
async def unit_test_dataset(request: FlowRunRequest = FlowRunRequest()):
    logger = get_run_logger()

    with open(f"{CONFIG.dataset_folder}/{request.dataset_name}.pkl", "rb") as f:
        raw_dataset = pickle.load(f)
        dataset = Dataset(**raw_dataset)

    # 生成subflow
    flow_list = []
    skip_num = request.dataset_start_index
    index = -1
    for class_info in dataset:
        if request.calss_name and class_info.class_name != request.calss_name:
            continue
        for method_info in class_info:
            index += 1
            # if not method_info.signature in request.complex_list:
            #     continue
            if skip_num > 0:
                skip_num -= 1
                continue
            # if index not in li:  # debug only
            #     continue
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
            clover_request.dataset_name = request.dataset_name
            clover_request.is_pru = request.is_pru
            clover_request.is_mutation = request.is_mutation
            clover_request.dataset_id = index
            clover_request.source_function_start = method_info.start
            clover_request.source_function_end = method_info.end

            template_folder = CONFIG.bc_template_folder if request.mode == CoverageMode.BRANCH_COVERAGE else CONFIG.lc_template_folder
            clover_request.system_prompt_template = open(f"{template_folder}/system_prompt.txt").read()
            clover_request.init_prompt_template = open(f"{template_folder}/init_prompt.txt").read()
            clover_request.analysis_prompt_template = open(f"{template_folder}/analysis_prompt.txt").read()
            clover_request.success_prompt_template = open(f"{template_folder}/success_prompt.txt").read()
            clover_request.failure_prompt_template = open(f"{template_folder}/failure_prompt.txt").read()
            clover_request.error_prompt_template = open(f"{template_folder}/error_prompt.txt").read()
            clover_request.mut_prompt_template = open(f"{template_folder}/mutation_prompt.txt").read()
            clover_request.pru_prompt_template = open(f"{template_folder}/pru_prompt.txt").read()
            clover_request.pru_init_prompt_template = open(f"{template_folder}/pru_init_prompt.txt").read()
            clover_request.pru_System_prompt_template = open(f"{template_folder}/pru_System_prompt.txt").read()
            flow_list.append(unit_test(clover_request))
            if len(flow_list) >= request.dataset_size:
                break
        if len(flow_list) >= request.dataset_size:
            break
    logger.info(f"flow count: {len(flow_list)}")
    start_time_ms = int(time.time() * 1000)
    taskName = f"{request.dataset_name}_{start_time_ms}"
    # 先塞一个
    batch_attempt_status = BatchAttemptStatus(
        now="Running",
        task_name=taskName,
        attempts=[],
        flow_run_request=request,
        start_time_ms=start_time_ms,
        end_time_ms=0,
        dataset=f"{request.dataset_name}",
        mode=request.mode
    )
    db = Database()
    db.insert(batch_attempt_status)
    now_doc_id = db.get_last_doc_id()
    flow_worker_pool = WorkerPool()
    result_list: List[AttemptStatus] = await flow_worker_pool.run(flow_list)

    end_time_ms = int(time.time() * 1000)
    request.dataset_size = len(result_list)
    batch_attempt_status = BatchAttemptStatus(
        now="Finish",
        task_name=taskName,
        attempts=result_list,
        flow_run_request=request,
        start_time_ms=start_time_ms,
        end_time_ms=end_time_ms,
        dataset=f"{request.dataset_name}",
        mode=request.mode,
        doc_id=now_doc_id
    )
    # db = Database()
    db.delete([now_doc_id])
    db.insert(batch_attempt_status)
    # db.update(now_doc_id,[batch_attempt_status], end_time_ms)
    # db.update(doc_id=130, attempts=result_list)  # debug only
    return batch_attempt_status


if __name__ == '__main__':
    unit_test_dataset.serve("单元测试生成任务")

