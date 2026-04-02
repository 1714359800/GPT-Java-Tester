from bs4 import BeautifulSoup
import re


class JaCoCoReportProcessor:
    def __init__(self, report_html):
        self.report_html = report_html
        self.java_code = ""
        self.coverage_info = {}  # 存储行号及对应的覆盖状态

    def parse_report(self):
        """解析 JaCoCo HTML 报告并记录每个条件的覆盖状态。"""
        soup = BeautifulSoup(self.report_html, 'html.parser')
        code_block = soup.find('pre', class_='source lang-java linenums')

        if code_block:
            self.java_code = code_block.get_text()

            # 遍历代码块中的行以提取覆盖信息
            for line in code_block.find_all('span'):
                line_id = line.get('id')
                if line_id and line_id.startswith('L'):
                    line_num = int(line_id[1:])  # 提取行号
                    # 根据类名确定覆盖情况
                    if 'fc' in line.get('class', []):
                        self.coverage_info[line_num] = 'Fully Covered'
                    elif 'pc' in line.get('class', []):
                        self.coverage_info[line_num] = 'Partially Covered'
                    elif 'nc' in line.get('class', []):
                        self.coverage_info[line_num] = 'Not Covered'

    def remove_empty_lines(self):
        """删除 Java 代码中的空行并更新行号。"""
        # 分割代码为行，过滤掉空行
        lines = self.java_code.splitlines()
        non_empty_lines = [line for line in lines if line.strip() != ""]

        # 更新行号
        new_coverage_info = {}
        for new_index, line in enumerate(non_empty_lines):
            new_line_number = new_index + 1  # 行号从 1 开始
            # 更新行号映射
            original_line_number = lines.index(line) + 1  # 获取原始行号
            if original_line_number in self.coverage_info:
                new_coverage_info[new_line_number] = self.coverage_info[original_line_number]

        self.java_code = "\n".join(non_empty_lines)  # 加入新的非空行
        self.coverage_info = new_coverage_info  # 更新行号映射

    def convert_to_dead_code(self, start, end):
        """将完全覆盖的条件修改为死代码。"""
        lines = self.java_code.splitlines()
        modified_lines = []

        for idx, line in enumerate(lines):
            line_num = idx + 1  # 行号从 1 开始

            # 检查 if 语句
            if 'if' in line:
                # 判断该 if 的覆盖情况
                if line_num in self.coverage_info:
                    if self.coverage_info[line_num] == 'Fully Covered':
                        # 将 if 条件修改为死代码
                        line = re.sub(r'if\s*\(.*?\)', 'if (false)', line)
                    elif self.coverage_info[line_num] == 'Partially Covered':
                        # print(self.coverage_info[line_num+1])
                        # 可根据需要决定是否将其改为 true
                        if self.coverage_info[line_num+1] == "Fully Covered" and 'else' not in lines[line_num] and 'if' not in lines[line_num]:
                            line = re.sub(r'if\s*\(.*?\)', 'if (false)', line)
                        elif self.coverage_info[line_num+1] == "Not Covered" and 'else' not in lines[line_num] and 'if' not in lines[line_num]:
                            line = re.sub(r'if\s*\(.*?\)', 'if (true)', line)

            # 检查循环语句 (比如 while)
            elif 'while' in line:
                if line_num in self.coverage_info and self.coverage_info[line_num] == 'Fully Covered':
                    line = re.sub(r'while\s*\(.*?\)', 'while (false)', line)

            modified_lines.append(line)

        self.java_code = "\n".join(modified_lines[start:end])

    def get_modified_code(self):
        """返回修改后的 Java 代码。"""
        return self.java_code


def all_process(file_name, start, end):
    with open(file_name, 'r', encoding='utf-8') as file:
        html_content = file.read()
    jacoco_report_html = html_content

    processor = JaCoCoReportProcessor(jacoco_report_html)

    # 解析报告并修改覆盖为死代码
    processor.parse_report()
    # print(processor.coverage_info)
    processor.convert_to_dead_code(start,end)

    # 输出修改后的 Java 代码
    modified_java_code = processor.get_modified_code()
    # print("Modified Java Code:\n")
    # print(modified_java_code)
    # print(processor.coverage_info)
    return modified_java_code

if __name__ == '__main__':
    all_process("D:\\java_workspace\\test_java\\target\\site\\jacoco\\default\\test.java.html",0,-1)
    all_process("D:\\java_workspace\\test_java\\target\\site\\jacoco\\default\\test.java.html", 3, 5)