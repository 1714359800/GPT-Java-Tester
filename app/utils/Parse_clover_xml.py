import xml.etree.ElementTree as ET
import os

def parse_clover_xml(xml_file_path, package_name, class_name, start_line, end_line):
    # 检查 XML 文件是否存在
    if not os.path.exists(xml_file_path):
        raise FileNotFoundError(f"File not found: {xml_file_path}")

    # 解析 XML 文件
    tree = ET.parse(xml_file_path)
    root = tree.getroot()

    # 查找对应的包
    package_found = False
    for package in root.findall(".//package"):
        if package.get("name") == package_name:
            package_found = True
            # print(f"Found package: {package_name}")

            for file in package.findall(".//file"):

                # 查找对应的类
                for clazz in file.findall(".//class"):
                    if clazz.get("name") == class_name:
                        # print(f"Found class: {class_name}")

                        # 提取行覆盖信息
                        coverage_info = []
                        for line in file.findall("line"):
                            # print(line.get("num"))
                            line_number = int(line.get("num"))
                            if start_line <= line_number <= end_line:
                                line_info = {
                                    "num": line.get("num"),
                                    "count": line.get("count"),
                                    "type": line.get("type"),
                                    "truecount": line.get("truecount"),
                                    "falsecount": line.get("falsecount")
                                }
                                coverage_info.append(line_info)

                        return coverage_info
            break

    if not package_found:
        print(f"Package '{package_name}' not found in the XML.")
    return None

# 示例用法
if __name__ == "__main__":
    # 设定要解析的 XML 文件路径和查找条件
    clover_xml_file = './project/1714359800_TestJavaAgent/target/site/clover/clover.xml'  # 替换为 clover.xml 文件的实际路径
    package_name = 'org.apache.commons.cli'  # 替换为实际的包名
    class_name = 'AmbiguousOptionException'         # 替换为实际的类名
    start_line = 14                # 指定开始行数
    end_line = 31                  # 指定结束行数

    try:
        coverage_info = parse_clover_xml(clover_xml_file, package_name, class_name, start_line, end_line)
        if coverage_info is not None:
            print("Coverage Information:")
            for line in coverage_info:
                print(line)
        else:
            print("No coverage information found.")
    except Exception as e:
        print(f"Error: {e}")
