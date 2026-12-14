"""教师评分工作台服务层。

按业务职责拆分自 app/api/teacher_scoring.py（纯搬运重构）：
- constants: 常量与数据目录
- common: 跨域小工具
- schema_patches: 运行时建表/补列
- access: 权限与资源归属
- serializers: 模型序列化
- storage / exam_materials / package_parsing / parse_pipeline: 文件与解析
- standards_service / result_processing / mcp_grading / grading_jobs / excel_export: 业务核心
"""
