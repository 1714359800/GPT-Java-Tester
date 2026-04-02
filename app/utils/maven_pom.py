import xml.etree.ElementTree as ET
import re


def add_clover_plugin(pom_file):
    # 注册命名空间（处理带命名空间的POM文件）
    ET.register_namespace('', "http://maven.apache.org/POM/4.0.0")
    ns = {'mvn': 'http://maven.apache.org/POM/4.0.0'}

    # 解析POM文件
    tree = ET.parse(pom_file)
    root = tree.getroot()

    # 定位或创建 build -> plugins 节点
    build = root.find('mvn:build', ns)
    if build is None:
        build = ET.SubElement(root, 'build')

    plugins = build.find('mvn:plugins', ns)
    if plugins is None:
        plugins = ET.SubElement(build, 'plugins')

    # 检查是否已存在 Clover 插件
    for plugin in plugins.findall('mvn:plugin', ns):
        if plugin.find('mvn:groupId', ns).text == 'org.openclover' and \
                plugin.find('mvn:artifactId', ns).text == 'clover-maven-plugin':
            print("Clover plugin already exists, skipping addition.")
            return

    # 创建新插件配置
    new_plugin = ET.Element('plugin')
    ET.SubElement(new_plugin, 'groupId').text = 'org.openclover'
    ET.SubElement(new_plugin, 'artifactId').text = 'clover-maven-plugin'
    ET.SubElement(new_plugin, 'version').text = '4.5.1'

    config = ET.SubElement(new_plugin, 'configuration')
    ET.SubElement(config, 'generatePdf').text = 'true'
    ET.SubElement(config, 'generateXml').text = 'true'
    ET.SubElement(config, 'generateHtml').text = 'true'
    ET.SubElement(config, 'generateJson').text = 'true'

    # 将新插件插入到 plugins 节点中（默认追加到最后）
    plugins.append(new_plugin)

    # 美化 XML 输出（保留缩进）
    xml_str = ET.tostring(root, encoding='utf-8', method='xml').decode()
    xml_str = re.sub(r'><', '>\n<', xml_str)  # 简单换行美化

    # 写回文件
    with open(pom_file, 'w', encoding='utf-8') as f:
        f.write('<?xml version="1.0" encoding="UTF-8"?>\n')
        f.write(xml_str)

    print("Clover plugin added successfully!")