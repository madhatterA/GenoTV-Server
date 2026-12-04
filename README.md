# GenoTV Server

<img src="branding/official_logo.png" width="120" alt="GenoTV Server logo">

[Content policy](#content-policy-and-lawful-use) · [فارسی](#فارسی)

GenoTV Server, also called **GenoMeta**, is the self-hosted Title API for GenoTV. It serves a unified movie and TV catalog that combines metadata and ratings from [TMDB](https://www.themoviedb.org/), [OMDb](https://www.omdbapi.com/), and [IMDb](https://data.imdb.com/non-commercial-datasets/). GenoTV uses it to browse, search, and display title details.

## Why self-host it?

The project makes it possible to deploy a copy of the Title API with a hosting provider or in a region of your choice. A local instance with imported data can keep title search and browsing available during an internet shutdown or international connectivity disruption, as long as the device can still reach that instance. Video playback depends separately on access to the streaming provider.

Providers can also run their own instance with a complete catalog they are authorized to use. PostgreSQL holds the catalog, and GenoMeta uses custom ranking to order results. [Meilisearch](https://www.meilisearch.com/docs/capabilities/full_text_search/relevancy/typo_tolerance_settings) provides fast, typo-tolerant search for indexed titles and people. PostgreSQL handles broader catalog lookups.

## Content policy and lawful use

GenoTV is a search and playback client for Iranian media providers. Each provider controls its catalog, media hosting, and access terms. A search result does not grant permission to watch, download, or share a work. Use only sources you are authorized to access.

**GenoTV and GenoMeta do not host third-party movies, TV episodes, or provider video streams and will never host them.** For DMCA takedown requests about a video hosted by a third party, contact the provider hosting that video directly. For concerns about material in this repository or a specific GenoTV search result, contact the GenoTV maintainers.

Movie and series descriptions and other title metadata are served by the separately hosted GenoMeta Title API. The metadata database includes data from TMDB and other credited sources. The populated database is separate from the source repositories.

## Build and run

Build the server with Go 1.26:

```sh
go build -o genometa .
```

Set up PostgreSQL and import a catalog you have rights to use. See the [database schema and migration order](docs/SCHEMA.md). Configure Meilisearch if you need indexed search, and supply your own upstream credentials if you enable live TMDB or OMDb lookups. Once the service is running, point GenoTV to its address under **Title API** settings.

## Database availability

**This repository contains the server application, configuration templates, and empty database schemas. The populated database is separate.** We plan to publish a downloadable catalog on Kaggle once redistribution permissions are confirmed. A download link will be added here when it is available.

This product uses the TMDB API but is not endorsed or certified by TMDB. See the [TMDB attribution guidelines](https://www.themoviedb.org/about/logos-attribution).

## Contributors

- **Project maintainer** — [madhatterA](https://github.com/madhatterA)
- **AI assistants** — Claude, Gemini, Codex, DeepSeek, GLM, and Kimi

## فارسی

<div dir="rtl">

<p>گنو تیوی سرور، با نام <strong>GenoMeta</strong>، سرویس اطلاعات فیلم و سریال گنو تیوی است که می‌توانید روی سرور خودتان اجرا کنید. این سرویس اطلاعات و امتیازهای <a href="https://www.themoviedb.org/">TMDB</a>، <a href="https://www.omdbapi.com/">OMDb</a> و <a href="https://data.imdb.com/non-commercial-datasets/">IMDb</a> را در یک فهرست یکپارچه جمع می‌کند. گنو تیوی برای مرور، جست‌وجو و نمایش جزئیات فیلم و سریال از این سرویس استفاده می‌کند.</p>

<h3>چرا روی سرور خودتان اجرا کنید؟</h3>

<p>می‌توانید یک نسخه از سرویس اطلاعات عناوین را در منطقه یا روی سرویس میزبانی دلخواهتان راه‌اندازی کنید. اگر داده‌ها از قبل وارد شده باشند و دستگاه هنوز به سرور محلی دسترسی داشته باشد، هنگام قطع یا اختلال اینترنت بین‌المللی می‌توانید همچنان عناوین را مرور و جست‌وجو کنید. پخش ویدیو به دسترسی به سرویس پخش هم نیاز دارد.</p>

<p>سرویس‌های پخش هم می‌توانند نسخهٔ خودشان را با یک فهرست کامل که اجازهٔ استفاده از آن را دارند راه‌اندازی کنند. PostgreSQL فهرست را نگه می‌دارد و GenoMeta با روش رتبه‌بندی خودش نتایج را مرتب می‌کند. <a href="https://www.meilisearch.com/docs/capabilities/full_text_search/relevancy/typo_tolerance_settings">Meilisearch</a> جست‌وجوی سریع عناوین و افرادِ نمایه‌شده را فراهم می‌کند و غلط‌های تایپی را هم در نظر می‌گیرد. جست‌وجوی گسترده‌تر در فهرست از طریق PostgreSQL انجام می‌شود.</p>

<h3>سیاست محتوا و استفادهٔ قانونی</h3>

<p>گنو تیوی برنامه‌ای برای جست‌وجو و پخش از طریق ارائه‌دهندگان ایرانی محتوا است. هر ارائه‌دهنده فهرست آثار، میزبانی و شرایط دسترسی خودش را مدیریت می‌کند. نمایش یک عنوان در نتایج جست‌وجو مجوز تماشا، دانلود یا انتشار آن نیست. فقط از منابعی استفاده کنید که اجازهٔ دسترسی به آن‌ها را دارید.</p>

<p><strong>گنو تیوی و GenoMeta فیلم‌ها، قسمت‌های سریال و جریان‌های ویدیویی متعلق به ارائه‌دهندگان دیگر را میزبانی نمی‌کنند و هرگز این کار را نخواهند کرد.</strong> برای درخواست حذف تحت DMCA دربارهٔ ویدیویی که شخص ثالث میزبانی می‌کند، مستقیماً با ارائه‌دهندهٔ میزبان تماس بگیرید. اگر نگرانی شما مربوط به محتوای همین مخزن یا یکی از نتایج جست‌وجوی گنو تیوی است، با گردانندگان گنو تیوی تماس بگیرید.</p>

<p>توضیحات فیلم‌ها و سریال‌ها و سایر فرادادهٔ عناوین از طریق سرویس GenoMeta ارائه می‌شوند که جداگانه میزبانی می‌شود. پایگاه دادهٔ فراداده شامل داده‌های TMDB و دیگر منابع ذکرشده است و نسخهٔ حاوی داده جدا از مخازن کد منبع نگهداری می‌شود.</p>

<h3>ساخت و اجرا</h3>

<p>سرور را با Go نسخهٔ ۱٫۲۶ بسازید.</p>

<pre dir="ltr"><code>go build -o genometa .</code></pre>

<p>PostgreSQL را راه‌اندازی کنید و داده‌هایی را که اجازهٔ استفاده از آن‌ها را دارید وارد کنید. <a href="docs/SCHEMA.md">ساختار پایگاه داده و ترتیب مهاجرت‌ها</a> مراحل را توضیح می‌دهد. برای جست‌وجوی نمایه‌شده، Meilisearch را تنظیم کنید. اگر دریافت اطلاعات زنده از TMDB یا OMDb را فعال می‌کنید، از اطلاعات دسترسی خودتان استفاده کنید. پس از راه‌اندازی، آدرس سرور را در بخش <bdi>Title API</bdi> تنظیمات گنو تیوی وارد کنید.</p>

<h3>وضعیت انتشار پایگاه داده</h3>

<p><strong>این مخزن شامل برنامهٔ سرور، نمونه‌های پیکربندی و ساختار خالی پایگاه داده است. پایگاه دادهٔ پرشده جداگانه منتشر می‌شود.</strong> برنامه داریم پس از تأیید مجوزهای بازنشر، نسخهٔ قابل دانلود را در Kaggle منتشر کنیم. پس از انتشار، پیوند دانلود همین‌جا قرار می‌گیرد.</p>

<p>این محصول از API سرویس TMDB استفاده می‌کند و TMDB آن را تأیید یا گواهی نکرده است. <a href="https://www.themoviedb.org/about/logos-attribution">راهنمای ذکر منبع TMDB</a> را ببینید.</p>

</div>
