"""Hand-labelled known-item queries and deterministic synthetic DCC history only."""

from dataclasses import dataclass, replace
import random

SEED = 45023
APPS = ("Maya", "Houdini", "Blender", "Nuke")


@dataclass(frozen=True)
class Scope:
    owner: str
    client: str
    context: str
    instances: tuple[str, ...]


SCOPE = Scope("studio-a", "client-27", "ctx-river", tuple(app + "-1" for app in APPS))


@dataclass(frozen=True)
class Record:
    ref: str
    kind: str
    text: str
    instance: str
    owner: str = SCOPE.owner
    client: str = SCOPE.client
    context: str = SCOPE.context


@dataclass(frozen=True)
class Case:
    group: str
    query: str
    target: Record


# Only the passage column is searchable. Labels, types and questions are not
# appended to the target. Each question seeks one specific historical record.
_LABELS = (
    ("id", "RCPT-48271", "Maya", "receipt", "DCC Buddy 回执 RCPT-48271 | Alembic 已写出，跳过隐藏的 boat_proxy。"),
    ("id", "谁接走了 FX-2074 的夜班？", "Houdini", "handoff", "交班单 FX-2074 / 凌晨由小伍续算瀑布泡沫，保留检查点。"),
    ("id", "找 rig_0619 眼皮修复", "Maya", "task", "RIG_0619 · eyelid corrective blend shape 需要重画右眼外角权重。"),
    ("id", "comp v103 和 v104 的取舍", "Nuke", "chat", "阿溪：comp v103 高光截断，确认采用 v104，旧版只用于对照。"),
    ("id", "publish ticket PUB-9901 的状态", "Blender", "receipt", "PUB-9901 export rejected | linked collection has a local override."),
    ("id", "回看标记 MK-7008", "Nuke", "marker", "MK-7008 帧标记：桥拱下倒影出现一道蓝边，待清理。"),
    ("id", "SIM-307 的下一步计划", "Houdini", "plan", "SIM-307 / after approval split the whitewater pass into two wedges."),
    ("id", "客户说的包版本 2.14.7", "Blender", "chat", "琳：插件包 2.14.7 已确认可以读旧的材质预设。"),

    ("short", "穿模", "Maya", "task", "服装穿模修复：坐下时风衣下摆陷进左侧大腿，增加碰撞厚度。"),
    ("short", "滑步", "Blender", "chat", "阿文：脚掌接触地面仍向前滑动，锁住落脚点再烘焙动画。"),
    ("short", "黑帧", "Nuke", "receipt", "Read verification found a single black frame in the middle of the plate."),
    ("short", "爆点", "Houdini", "chat", "小川：粒子爆点来自源速度异常，把尖峰限制到每秒八米。"),
    ("short", "漏光", "Blender", "task", "Close the gap under the door to stop light leaking into the interior."),
    ("short", "拖尾", "Nuke", "marker", "合成检查标记：雨刷经过车窗后出现拖尾，缩短矢量模糊快门。"),
    ("short", "断骨", "Maya", "handoff", "交给绑定组：导入动作后手腕骨骼的父子链断开，先恢复层级。"),
    ("short", "白沫", "Houdini", "plan", "下一轮给浪尖补一层白沫，岸边维持原先的水花密度。"),

    ("cross_language", "如何找回丢失的贴图路径", "Maya", "chat", "Lin: reconnect missing texture files by remapping the old network drive to the project root."),
    ("cross_language", "谁负责清掉绿幕反色", "Nuke", "handoff", "Jin will take over suppressing green spill around the actor's hair after lunch."),
    ("cross_language", "让布料稳定下来再开拍", "Houdini", "plan", "Add a preroll so the cloth simulation settles before the first visible frame."),
    ("cross_language", "why does the glass look opaque", "Blender", "chat", "小路：玻璃失去透明度是因为透射权重被清零，调回一即可。"),
    ("cross_language", "recover the broken facial controls", "Maya", "task", "修复面部表情控制器失效的问题，重新连接眉毛和嘴角驱动。"),
    ("cross_language", "镜头边缘变形的校正回执", "Nuke", "receipt", "Lens undistortion finished successfully. Straight lines now remain straight at the image borders."),
    ("cross_language", "where did the smoke vanish", "Houdini", "marker", "山谷镜头标注：烟雾飘出容器边界后突然消失，扩大求解区域。"),
    ("cross_language", "打包外部资源的结果", "Blender", "receipt", "Pack external resources finished. All linked images are embedded in the project file."),

    ("ambiguity", "Maya 里的 freeze 怎么做才不弄坏蒙皮", "Maya", "chat", "绑定群：Maya Freeze Transformations 要在绑定蒙皮之前做，别重置关节朝向。"),
    ("ambiguity", "Blender 里应用缩放前的提醒", "Blender", "task", "Blender Apply Scale 之前先复制共享网格，避免联动修改其他实例。"),
    ("ambiguity", "Houdini 的节点缓存如何清空", "Houdini", "chat", "Houdini 讨论：清理 SOP 节点缓存前先保存当前模拟检查点。"),
    ("ambiguity", "Nuke 怎么释放缓存占用", "Nuke", "chat", "Nuke 合成群：从 Cache 菜单清除 Viewer 缓存，腾出内存后再回放。"),
    ("ambiguity", "Maya reference 换版本交给谁", "Maya", "handoff", "Maya 场景引用版本切换转交小景，需保留 reference edits。"),
    ("ambiguity", "Blender 的相机跟踪约束", "Blender", "marker", "Blender 标记：相机 Track To 约束目标填错，当前指向旧的 Empty。"),
    ("ambiguity", "Nuke camera tracking solve 结果", "Nuke", "receipt", "Nuke CameraTracker 完成相机反求，平均误差低于半个像素。"),
    ("ambiguity", "Houdini 的 UV 展开计划", "Houdini", "plan", "Houdini UV Flatten 先沿管道背面切缝，第二轮校正拉伸。"),

    ("scene", "灯塔转场的第一帧标记", "Nuke", "marker", "灯塔镜头场记：转场从第 113 帧开始，切点对齐上一镜的闪光。"),
    ("scene", "SQ08_SH025 桨叶入水位置", "Houdini", "marker", "场景 SQ08_SH025 | 船桨在第 62 帧接触水面，涟漪应从右舷扩散。"),
    ("scene", "旧车库门的 pivot 锚点", "Maya", "marker", "场景标记 garageDoor：旋转中心移到上方铰链，旧车库开门动画从这里对齐。"),
    ("scene", "forest.blend 哪棵树留作前景", "Blender", "marker", "forest.blend / 前景树标记：保留河边歪脖松，其他松树转成集合实例。"),
    ("scene", "frame 184 那个红色批注", "Nuke", "marker", "帧 184 红色批注：船头遮罩漏了一小块，被浪花挡住的部分也要补上。"),
    ("scene", "哪段需要重算落石", "Houdini", "task", "山崖碎石二次碰撞不对，只重模拟第 80 至 96 帧的崩塌片段。"),
    ("scene", "屋顶追逐预演的机位", "Maya", "plan", "屋顶追逐 previs 计划用低角度长焦机位，让远处的钟楼压住画面。"),
    ("scene", "夜市 neon 招牌放哪层", "Blender", "handoff", "夜市场景交接：霓虹灯牌单独归入 Signs 集合，拆出发光层给合成。"),

    ("paraphrase", "渲染队列卡住以后怎么恢复的", "Blender", "receipt", "农场作业停滞，释放失联工作节点的租约后成功重新排队。"),
    ("paraphrase", "把两眼看到的画面对调", "Nuke", "task", "立体合成修正任务：左右视图接反，需要互换双目通道。"),
    ("paraphrase", "谁来接手角色的头发", "Maya", "handoff", "毛发梳理转由云舟负责，角色组交出的导向线不要删除。"),
    ("paraphrase", "keep debris from passing through the floor", "Houdini", "plan", "Increase collision substeps to prevent fragments tunneling below the ground plane."),
    ("paraphrase", "背景太抢眼怎么弱化", "Blender", "chat", "小何：远景颜色过于鲜艳，把饱和度降下来，主体就更突出了。"),
    ("paraphrase", "镜头抖得厉害的补救方案", "Nuke", "plan", "先对手持素材做运动稳定，再裁去四周空出来的边。"),
    ("paraphrase", "重名物体自动改名了吗", "Maya", "receipt", "检查结束：重复节点名称均追加了唯一后缀，层级未改变。"),
    ("paraphrase", "水流改慢这件事传给谁了", "Houdini", "handoff", "河道流速下调的需求已转给特效师安安，下一版降低初始速度。"),
)

CASES = tuple(
    Case(group, query, Record(f"r{number:03}", kind, text, app + "-1"))
    for number, (group, query, app, kind, text) in enumerate(_LABELS, 1)
)

# Each tuple contains a host-specific subject and a plausible follow-up.
_SUBJECTS = {
    "Maya": (
        ("reference edits", "核对 namespace"), ("骨骼权重", "paint skin weights"),
        ("相机缓存", "bake camera keys"), ("cloth solver", "确认开始帧"),
        ("Alembic 导出", "排除隐藏物体"), ("UV 展开", "标出接缝"),
        ("Freeze Transformations", "检查 pivot"), ("贴图路径", "核对 UDIM 编号"),
    ),
    "Houdini": (
        ("FLIP 白水", "检查粒子寿命"), ("SOP cache", "对比磁盘占用"),
        ("烟雾模拟", "verify voxel size"), ("UV seams", "检查密度"),
        ("布料碰撞", "rebuild constraints"), ("碎石缓存", "检查落点"),
        ("水流速度", "确认起始帧"), ("泡沫密度", "核对水面遮罩"),
    ),
    "Blender": (
        ("camera tracking", "检查相机缩放"), ("玻璃材质", "review shader nodes"),
        ("集合实例", "核对外部引用"), ("Apply Scale", "检查负缩放"),
        ("灯光测试", "compare shadows"), ("texture pack", "补齐法线图"),
        ("步行动画", "检查脚掌关键帧"), ("渲染队列", "compare samples"),
    ),
    "Nuke": (
        ("Viewer 缓存", "check free memory"), ("CameraTracker", "比较误差"),
        ("motion blur", "检查拖影"), ("Read 素材", "核对帧范围"),
        ("调色合成", "确认高光"), ("绿幕抠像", "review edge matte"),
        ("镜头畸变", "check overscan"), ("左右眼合成", "检查通道名"),
    ),
}
_TEMPLATES = (
    ("chat", "小羽：{item} 今天能过吗？ 阿石：我先{check}。"),
    ("chat", "Review room | {item} looks different in the preview. Please {check}."),
    ("chat", "场景群：{item} 旧版只留对比，等明天再{check}。"),
    ("plan", "周三计划：{item} 出两版对照，之后{check}。"),
    ("plan", "Next pass for {item}: {check} before client review."),
    ("task", "TASK-{num} 分给小柏，{item} 还要{check}。"),
    ("task", "待办 | {check}，确认 {item} 后关单。"),
    ("marker", "场景标记 frame {frame} · {item} 看这里，{check}。"),
    ("marker", "黄签 f{frame} / {item} 从本帧开始变化。"),
    ("receipt", "RCPT-{num} | {item} validation complete, no warnings."),
    ("receipt", "工具回执 JOB-{num}，{item} 写入成功，别忘了{check}。"),
    ("handoff", "夜班交接 {item} → 小舟，早班请{check}，沿用当前版本。"),
)


def corpus() -> list[Record]:
    rng = random.Random(SEED)
    records = [case.target for case in CASES]
    # Adversarial near matches differ in exactly one access constraint.
    for case in CASES:
        for tag, overrides in (
            ("owner", {"owner": "studio-b"}),
            ("client", {"client": "client-28"}),
            ("context", {"context": "ctx-desert"}),
            ("instance", {"instance": case.target.instance.replace("-1", "-2")}),
        ):
            records.append(replace(case.target, ref=f"{tag}-{case.target.ref}",
                                   text=case.query + " " + case.target.text, **overrides))

    number = 0
    for shot in range(1, 21):
        for app in APPS:
            for kind, template in _TEMPLATES:
                number += 1
                item, check = rng.choice(_SUBJECTS[app])
                summary = template.format(item=item, check=check, frame=rng.randint(1, 240),
                                          num=48000 + number)
                prefix = f"{app} SQ03_SH{shot:03} v{rng.randint(90, 110):03}"
                records.append(Record(f"n{number:04}", kind, f"{prefix} | {summary}", app + "-1"))
    rng.shuffle(records)
    return records
