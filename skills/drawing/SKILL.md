---
name: drawing
description: 画图与改图：什么时候该画、style 和尺寸怎么挑、出图之后怎么交给用户、报错怎么读
tools: [draw_image, edit_image, image_job, send_file, read]
---

# 画图

本机有一张卡跑着 ComfyUI。三个工具分工固定：`draw_image` 从头画，`edit_image` 在已有图上改，`image_job` 取回或取消没画完的活。节点图是 workflow 文件的事，你碰不到，也不需要碰。

## 用到的工具

`skill` 返回的开头会列一遍这件事要用的工具（front matter 的 `tools`）。那只是提醒，你实际能用的以工具表为准：同一件事换个会话、换个角色，能看到的工具可能不一样。缺哪个就换别的路走完这件事（比如没有 `send_file` 就把路径交给 `report`），不要假装调用一个你看不到的工具。

## 什么时候画

- 用户明确要图：「画一个…」「来张…」「做个封面」「把这张改成…」。
- 不要顺手配图。解释用的插图、烘托气氛的图，通常不是对方要的。

## 出图

先读 `draw_image` 的说明：它列着这个部署里有哪几个 style、每个 style 认哪些尺寸。用户说「二次元」「写实」时，挑描述最接近的 style；没把握就不传 style 用默认的，不要自己编名字。

- `prompt` 写画面本身：主体、动作、场景、风格、构图、光线、色调。中文可以。不要写「请帮我生成一张图」这种对工具说的话；尺寸用 `size` 参数，不要写进 prompt。
- `size` 只接受该 style 列出的那几个值。不确定就不传。
- `count` 最多 4；用户没要多张就给 1。
- `negative` 只有 style 说明里提到才传。任何 style 不认的参数，工具会直接报错并列出它认什么——那是提示，不是障碍。
- 不传 `seed` 时由工具采样并回报。用户说「再来一张类似的、别一样」，就沿用 prompt、不传 seed，而不是自己猜一个数字塞进去。

同样的请求（同一 workflow、同一套参数、同一数量）在半小时内会回到同一个 job，返回里 `dedup` 为 `true`：那是同一次渲染，不是又画了一张。要再画一张就改 seed 或改 prompt。

## 拿到什么

返回是 JSON，`state` 决定下一步：

- `done`：`images` 每项有 `image_id` 和 `path`。**把 path 交到用户手里**：有 `send_file` 就直接发；在 worker 里没有 `send_file`，就把 `path` 原样写进 `report` 的 `refs`，Router 会用 `message(files=[...])` 发给用户。path 已经在这个工作区里，不用改也不用拷；只把路径写进 digest，用户只会看到一段点不开的文字。
- `queued` / `submitted` / `running`：卡还在忙，返回里带 `job_id`。跟用户说一声在画了，之后用 `image_job(job_id=…)` 隔一会儿读一次；不要在一个回合里连刷。
- 失败以错误的形式回来，不是 JSON 字段（见下面「出错怎么读」）。

你没看见图。`seed` 是这次的基础种子，`seeds` 是每张实际用的。描述成品时只说用户要了什么，别编画面细节；也别为了「看看画成什么样」去 `read` 那个 png。

`job_id` 只活在这个进程里：网关重启后旧 id 查不到，这是正常的，不是图丢了。

## 改图

`edit_image(image_id=…, instruction=…)`：参考图按 `image_id` 从当前工作区里找，找不到就报错——只有这个工作区画出来的图才算数。

- `instruction` 写「改成什么样」：「把背景换成黄昏的海边」，不是「换背景」。
- `strength` 是偏离参考图的程度，0 到 1：越大越自由，越小越贴原图。只有 style 说明里提到才传。
- 改图只出 1 张，和出图共用同一张卡，一样会排队。
- 连续改同一张：拿改完那张的新 `image_id` 再改，不要回头改原图。

## 出错怎么读

- **参数写错了**：`the <style> style does not take a <x>`，或 `there is no image <id> in this workspace`。按它给的清单改这次调用；原样重试不会变好。
- **卡或工作流的问题**：`the draw queue is full (…)`——前面排满了，告诉用户稍等，别继续入队；`the draw failed: …`、`ComfyUI lost the prompt`、`the run did not finish within …s`——这次没画成，如实说。可以用同样的参数再试一次，但只试一次，并且把重试告诉用户。
- 带节点名的 `node <name> failed: …` 说明 workflow 文件本身坏了（模板里某个节点的参数不对）：重试没用，告诉用户需要人修。
